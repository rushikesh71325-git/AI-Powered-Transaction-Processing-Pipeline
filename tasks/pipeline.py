import logging
import uuid
import re
import json
import asyncio
from io import StringIO
from datetime import datetime, timezone
import pandas as pd
import numpy as np
from sqlalchemy import select
from celery import shared_task
from core.database import AsyncSessionLocal
from core.gemini import call_gemini_with_retry
from models.db_models import Job, Transaction, JobSummary, JobStatus, RiskLevel

# Configure logging for pipeline tasks
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def clean_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Cleans and standardizes the input transaction DataFrame.
    
    1. Exact Deduplication
    2. Date Standardization (to ISO 8601: YYYY-MM-DD)
    3. Amount Scrubbing (stripping symbols and commas, casting to float)
    4. Currency Normalization (uppercase ISO 4217)
    5. Status Normalization (uppercase)
    6. Category Pre-filling (defaulting blank to 'Uncategorised')
    7. Virtual ID generation for blank transaction IDs
    """
    # 1. Deduplicate exact duplicate rows
    initial_row_count = len(df)
    dedup_cols = ['txn_id', 'date', 'merchant', 'amount', 'currency', 'status', 'account_id']
    
    # We do a subset check based on core columns. We copy to avoid SettingWithCopyWarning
    df = df.drop_duplicates(subset=dedup_cols).copy()
    duplicates_removed = initial_row_count - len(df)
    logger.info(f"Deduplication step completed. Removed {duplicates_removed} duplicate rows.")

    # 2. Date Standardization
    def parse_date(date_val):
        if pd.isna(date_val):
            return pd.NaT
        date_str = str(date_val).strip()
        # Handle DD-MM-YYYY (e.g. 17-02-2024 -> 2024-02-17)
        if re.match(r'^\d{2}-\d{2}-\d{4}$', date_str):
            return pd.to_datetime(date_str, format='%d-%m-%Y', errors='coerce')
        # Handle standard parsing for YYYY/MM/DD or YYYY-MM-DD
        return pd.to_datetime(date_str, errors='coerce')

    df['date'] = df['date'].apply(parse_date)
    
    # Drop rows that fail date parsing entirely
    parsed_row_count = len(df)
    df = df.dropna(subset=['date'])
    dropped_dates = parsed_row_count - len(df)
    if dropped_dates > 0:
        logger.warning(f"Data Cleaning: Dropped {dropped_dates} rows due to invalid date formats.")

    # 3. Amount Scrubbing
    def clean_amount(val):
        if pd.isna(val):
            return 0.0
        val_str = str(val).replace('$', '').replace(',', '').strip()
        try:
            return float(val_str)
        except ValueError:
            logger.warning(f"Data Cleaning: Could not parse amount '{val}', defaulting to 0.0")
            return 0.0

    df['amount'] = df['amount'].apply(clean_amount)

    # 4. Currency Normalization
    df['currency'] = df['currency'].astype(str).str.upper().str.strip()

    # 5. Status Normalization
    df['status'] = df['status'].astype(str).str.upper().str.strip()

    # 6. Missing Category Pre-filling
    # Set blank or null category values to 'Uncategorised'
    df['category'] = df['category'].fillna('Uncategorised').replace('', 'Uncategorised')
    df['category'] = df['category'].astype(str).str.strip()

    # 7. Virtual ID generation for blank txn_ids
    df['txn_id'] = df['txn_id'].apply(
        lambda x: f"V-TXN-{uuid.uuid4()}" if pd.isna(x) or str(x).strip() == "" else str(x).strip()
    )

    logger.info(f"Data cleaning complete. Cleaned row count: {len(df)}")
    return df

def detect_anomalies(df: pd.DataFrame) -> pd.DataFrame:
    """
    Identifies and flags transactions that represent anomalies.
    
    1. Statistical Outlier: amount > 3x the median spend of the corresponding account_id.
    2. Domain Outlier: currency is USD but merchant is a known domestic Indian brand (Swiggy, Ola, IRCTC).
    """
    df['is_anomaly'] = False
    df['anomaly_reason'] = None
    
    if df.empty:
        return df

    # Compute the median amount per account_id based on all transactions in the CSV
    medians = df.groupby('account_id')['amount'].transform('median')
    
    def evaluate_row(row, median_val):
        reasons = []
        is_stat = row['amount'] > (3 * median_val)
        
        # Check domain outlier: USD currency and domestic merchant
        domestic_merchants = {'SWIGGY', 'OLA', 'IRCTC'}
        merchant_clean = str(row['merchant']).upper().strip()
        is_domain = (row['currency'] == 'USD') and (merchant_clean in domestic_merchants)
        
        if is_stat:
            # Format to 2 decimal places matching PRD guidelines
            reasons.append(
                f"Statistical Outlier: Amount ({row['amount']:.2f}) is more than 3x the account's median spend ({median_val:.2f})."
            )
        
        if is_domain:
            reasons.append(
                f"Domain Outlier: USD transaction detected for domestic merchant ({row['merchant']})."
            )
            
        if reasons:
            return True, "; ".join(reasons)
        return False, None

    # Evaluate row-by-row aligning with the Series index to prevent mapping alignment bugs
    eval_results = []
    for idx, row in df.iterrows():
        median_val = medians.loc[idx]
        is_anomaly, reason = evaluate_row(row, median_val)
        eval_results.append((is_anomaly, reason))
        
    df['is_anomaly'] = [r[0] for r in eval_results]
    df['anomaly_reason'] = [r[1] if r[0] else None for r in eval_results]
    
    logger.info(f"Anomaly detection complete. Flagged {df['is_anomaly'].sum()} transactions as anomalies.")
    return df

def classify_categories_batch(df: pd.DataFrame, batch_size: int = 25) -> pd.DataFrame:
    """
    Identifies 'Uncategorised' transactions and prompts the LLM to classify them in batches.
    Gracefully handles rate limits and updates row-level fields including LLM audit columns.
    """
    uncat_mask = df['category'] == 'Uncategorised'
    target_indices = df[uncat_mask].index.tolist()
    
    if not target_indices:
        logger.info("No uncategorized transactions to classify.")
        return df

    logger.info(f"Starting LLM classification for {len(target_indices)} uncategorized transactions in batches of {batch_size}...")

    # Initialize LLM audit columns if they don't exist
    if 'llm_category' not in df.columns:
        df['llm_category'] = None
    if 'llm_raw_response' not in df.columns:
        df['llm_raw_response'] = None
    if 'llm_failed' not in df.columns:
        df['llm_failed'] = False

    for i in range(0, len(target_indices), batch_size):
        batch_idx = target_indices[i:i + batch_size]
        batch_rows = df.loc[batch_idx]
        
        # Prepare list for prompt. Cast types to native Python types to avoid JSON serialization errors
        records_to_classify = [
            {
                "row_index": int(idx),
                "merchant": str(r['merchant']),
                "amount": float(r['amount']),
                "notes": str(r['notes']) if pd.notna(r['notes']) else ""
            }
            for idx, r in batch_rows.iterrows()
        ]
        
        prompt = f"""
        You are a financial classification assistant. Assign one category from the following canonical list to each transaction:
        Food, Shopping, Travel, Transport, Utilities, Cash Withdrawal, Entertainment, Other
        
        Input list of transactions:
        {json.dumps(records_to_classify, indent=2)}
        
        Format your response as a strict JSON object matching this exact schema:
        {{
            "classifications": [
                {{"row_index": <int>, "category": "<assigned_category>"}}
            ]
        }}
        """
        
        try:
            raw_response = call_gemini_with_retry(prompt)
            data = json.loads(raw_response)
            
            for item in data.get("classifications", []):
                idx = item.get("row_index")
                category = item.get("category")
                
                # Check for bounds security to verify LLM returned row index exists in our current batch
                if idx in batch_idx:
                    df.at[idx, 'llm_category'] = category
                    df.at[idx, 'category'] = category
                    df.at[idx, 'llm_raw_response'] = raw_response
                    
            logger.info(f"Successfully processed LLM classification batch of size {len(batch_idx)}")
            
        except Exception as e:
            logger.error(f"Error during batch classification call (rows {batch_idx}): {e}")
            # Graceful failure: mark audit fields to flag error, but allow the job to continue
            df.loc[batch_idx, 'llm_failed'] = True
            df.loc[batch_idx, 'llm_raw_response'] = f"Error during batch call: {str(e)}"
            
    return df

def generate_narrative_summary(df: pd.DataFrame) -> dict:
    """
    Pre-aggregates transaction statistics and queries Gemini to generate a spending narrative
    and assign a standardized risk level (low, medium, or high).
    """
    if df.empty:
        logger.warning("Empty DataFrame passed to generate_narrative_summary.")
        return {
            "total_spend_by_currency": {},
            "top_merchants": [],
            "anomaly_count": 0,
            "narrative": "No transactions found to summarize.",
            "risk_level": "low"
        }

    # 1. Pre-compute exact metrics to prevent LLM calculation hallucinations
    spend_by_curr = df.groupby('currency')['amount'].sum().to_dict()
    top_merchants_list = df['merchant'].value_counts().head(3).index.tolist()
    anomaly_count = int(df['is_anomaly'].sum())
    
    # 2. Package anomalies for qualitative context
    anomalies_sub = df[df['is_anomaly']]
    anomalies_data = [
        {
            "merchant": str(row['merchant']),
            "amount": float(row['amount']),
            "currency": str(row['currency']),
            "reason": str(row['anomaly_reason'])
        }
        for _, row in anomalies_sub.iterrows()
    ]
    
    # Include category distributions to help LLM write contextual insights
    category_spend = df.groupby('category')['amount'].sum().to_dict()
    
    prompt_context = {
        "total_spend_by_currency": spend_by_curr,
        "top_merchants": top_merchants_list,
        "anomaly_count": anomaly_count,
        "anomalies_observed": anomalies_data[:10], # Limit to first 10 anomalies to manage context size
        "category_spend_distribution": category_spend,
        "total_transactions": len(df)
    }

    prompt = f"""
    You are a professional financial controller auditing a transaction import job.
    Review the following pre-aggregated financial metrics and flagged anomalies:
    
    {json.dumps(prompt_context, indent=2)}
    
    Write a brief 2-3 sentence executive summary narrative explaining:
    - High-level spending patterns based on the category spend and top merchants.
    - A summary of any anomalies observed (e.g. why they were flagged).
    - General account health.
    
    Based on the volume and severity of the anomalies, assign a 'risk_level' (low, medium, or high).
    
    Your response MUST be a single strict JSON object matching this exact schema:
    {{
        "total_spend_by_currency": {{
            "<currency_code>": <float_amount>
        }},
        "top_merchants": ["<merchant_1>", "<merchant_2>", "<merchant_3>"],
        "anomaly_count": <int>,
        "narrative": "<executive_narrative_text>",
        "risk_level": "<low|medium|high>"
    }}
    
    Ensure you preserve the pre-computed metrics (total_spend_by_currency, top_merchants, anomaly_count) in the output.
    """

    try:
        raw_response = call_gemini_with_retry(prompt)
        data = json.loads(raw_response)
        
        # Validate that the response contains the required keys; fall back to pre-computed metrics if missing
        return {
            "total_spend_by_currency": data.get("total_spend_by_currency", spend_by_curr),
            "top_merchants": data.get("top_merchants", top_merchants_list),
            "anomaly_count": data.get("anomaly_count", anomaly_count),
            "narrative": data.get("narrative", "Data successfully parsed and audited. Spending narrative generated successfully."),
            "risk_level": data.get("risk_level", "low").lower()
        }
    except Exception as e:
        logger.error(f"Error generating narrative summary from Gemini: {e}")
        # Return graceful mathematical fallback representation in case of Gemini failures
        return {
            "total_spend_by_currency": spend_by_curr,
            "top_merchants": top_merchants_list,
            "anomaly_count": anomaly_count,
            "narrative": "Successfully processed transaction records. AI summary narrative could not be generated due to transient service issues.",
            "risk_level": "medium" if anomaly_count > 0 else "low"
        }

@shared_task(name="tasks.pipeline.process_transactions")
def process_transactions(job_id_str: str, csv_content: str):
    """
    Celery task entrypoint. Bridges the synchronous Celery execution threads
    to the asynchronous SQLAlchemy event loop.
    """
    logger.info(f"Celery worker received execution request for Job: {job_id_str}")
    asyncio.run(async_process_transactions(job_id_str, csv_content))

async def async_process_transactions(job_id_str: str, csv_content: str):
    """
    Orchestrates the transactional pipeline:
    1. Reads raw CSV and updates row counts in PostgreSQL
    2. Cleans and standardizes columns (Dates, Amounts, Virtual IDs)
    3. Evaluates statistical and domain anomalies
    4. Executes LLM category classification in batches
    5. Requests AI executive narrative and risk assessments
    6. Writes all outputs in a single atomic database commit
    """
    job_id = uuid.UUID(job_id_str)
    
    # 1. Update status to PROCESSING
    async with AsyncSessionLocal() as session:
        stmt = select(Job).where(Job.id == job_id)
        res = await session.execute(stmt)
        job = res.scalar_one_or_none()
        if not job:
            logger.error(f"Orchestration failure: Job {job_id} not found in DB.")
            return
        
        job.status = JobStatus.PROCESSING
        await session.commit()
        logger.info(f"Job {job_id} status updated to PROCESSING.")

    try:
        # 2. Parse CSV into DataFrame and record raw row counts
        df_raw = pd.read_csv(StringIO(csv_content))
        row_count_raw = len(df_raw)
        
        async with AsyncSessionLocal() as session:
            stmt = select(Job).where(Job.id == job_id)
            res = await session.execute(stmt)
            job = res.scalar_one()
            job.row_count_raw = row_count_raw
            await session.commit()

        # 3. Clean, normalize and detect outlier anomalies
        df_cleaned = clean_data(df_raw)
        df_anomalies = detect_anomalies(df_cleaned)
        
        # 4. Trigger Batch LLM classifications for uncategorized transactions
        df_classified = classify_categories_batch(df_anomalies)
        
        # 5. Fetch Gemini narrative spend insights
        summary_data = generate_narrative_summary(df_classified)
        
        # 6. Commit transaction records and summaries to PostgreSQL atomically
        async with AsyncSessionLocal() as session:
            # Re-fetch job to anchor it to current session transaction
            stmt = select(Job).where(Job.id == job_id)
            res = await session.execute(stmt)
            job = res.scalar_one()
            
            transactions_to_insert = []
            for _, row in df_classified.iterrows():
                # Extract native datetime object from Pandas Timestamp representation
                txn_date = row['date'].to_pydatetime() if hasattr(row['date'], 'to_pydatetime') else row['date']
                
                txn = Transaction(
                    job_id=job_id,
                    txn_id=row['txn_id'],
                    date=txn_date,
                    merchant=row['merchant'],
                    amount=row['amount'],
                    currency=row['currency'],
                    status=row['status'],
                    category=row['category'],
                    account_id=row['account_id'],
                    is_anomaly=bool(row['is_anomaly']),
                    anomaly_reason=row['anomaly_reason'] if pd.notna(row['anomaly_reason']) else None,
                    notes=row['notes'] if pd.notna(row['notes']) else None,
                    llm_category=row['llm_category'] if pd.notna(row['llm_category']) else None,
                    llm_raw_response=row['llm_raw_response'] if pd.notna(row['llm_raw_response']) else None,
                    llm_failed=bool(row['llm_failed']) if 'llm_failed' in row else False
                )
                transactions_to_insert.append(txn)
                
            session.add_all(transactions_to_insert)
            
            # Map aggregated spending statistics and narrative summary
            job_summary = JobSummary(
                job_id=job_id,
                total_spend_inr=float(summary_data['total_spend_by_currency'].get('INR', 0.0)),
                total_spend_usd=float(summary_data['total_spend_by_currency'].get('USD', 0.0)),
                top_merchants=summary_data['top_merchants'],
                anomaly_count=int(summary_data['anomaly_count']),
                narrative=summary_data['narrative'],
                risk_level=RiskLevel(summary_data['risk_level'])
            )
            session.add(job_summary)
            
            # Complete Job lifecycle
            job.status = JobStatus.COMPLETED
            job.row_count_clean = len(df_classified)
            job.completed_at = datetime.now(timezone.utc).replace(tzinfo=None)
            
            await session.commit()
            logger.info(f"SUCCESS: Job {job_id} fully processed and saved.")
            
    except Exception as e:
        logger.error(f"CRITICAL: Failed to process Job {job_id}. Reason: {e}", exc_info=True)
        async with AsyncSessionLocal() as session:
            stmt = select(Job).where(Job.id == job_id)
            res = await session.execute(stmt)
            job = res.scalar_one_or_none()
            if job:
                job.status = JobStatus.FAILED
                job.error_message = str(e)
                job.completed_at = datetime.now(timezone.utc).replace(tzinfo=None)
                await session.commit()




