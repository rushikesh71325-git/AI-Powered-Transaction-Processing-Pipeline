import csv
import uuid
import logging
from io import StringIO
from typing import List, Optional
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, UploadFile, File, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.database import get_db
from models.db_models import Job, Transaction, JobSummary, JobStatus
from api.schemas import (
    JobUploadResponse,
    JobStatusResponse,
    JobSummaryStats,
    JobResultsResponse,
    NarrativeSummarySchema,
    AnomalyDetailResponse,
    TransactionDetailResponse,
    JobListItem
)
from tasks.pipeline import process_transactions
from celery_worker import celery

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/jobs", tags=["Jobs"])

@router.post("/upload", response_model=JobUploadResponse, status_code=202)
async def upload_transactions(
    file: UploadFile = File(...),
    db: AsyncSession = Depends(get_db)
):
    """
    Accepts raw CSV upload, validates headers case-insensitively,
    creates a pending Job record, enqueues the Celery processing task, and returns immediately.
    """
    # 1. Read file stream
    try:
        content_bytes = await file.read()
        csv_content = content_bytes.decode("utf-8")
    except Exception as e:
        logger.error(f"Failed to read upload stream: {e}")
        raise HTTPException(status_code=400, detail="Invalid file formatting. Ensure file is standard text/csv.")

    if not csv_content.strip():
        raise HTTPException(status_code=400, detail="Uploaded CSV file is empty.")

    # 2. Extract and validate headers case-insensitively
    try:
        first_line = csv_content.splitlines()[0]
        reader = csv.reader(StringIO(first_line))
        headers = [h.strip().lower() for h in next(reader)]
    except Exception as e:
        logger.error(f"Failed to parse CSV headers: {e}")
        raise HTTPException(status_code=400, detail="Malformed CSV header structure.")

    required_headers = {
        "txn_id", "date", "merchant", "amount", "currency", 
        "status", "category", "account_id", "notes"
    }
    missing_headers = required_headers - set(headers)
    if missing_headers:
        raise HTTPException(
            status_code=400, 
            detail=f"Missing required CSV columns: {', '.join(sorted(missing_headers))}"
        )

    # 3. Create a pending Job in PostgreSQL
    job_id = uuid.uuid4()
    job = Job(
        id=job_id,
        filename=file.filename or "transactions.csv",
        status=JobStatus.PENDING,
        created_at=datetime.now(timezone.utc).replace(tzinfo=None)
    )
    db.add(job)
    await db.commit()
    await db.refresh(job)
    logger.info(f"Database Job {job_id} created in PENDING state.")

    # 4. Dispatch tasks asynchronously to Celery workers via Redis queue
    # We pass raw CSV contents to Celery task to avoid local volume storage mismatches in container networks
    process_transactions.delay(str(job_id), csv_content)
    logger.info(f"Celery task for Job {job_id} successfully enqueued.")

    return JobUploadResponse(
        job_id=job.id,
        filename=job.filename,
        status=job.status.value,
        message="File uploaded successfully. Processing enqueued."
    )

@router.get("/{job_id}/status", response_model=JobStatusResponse)
async def get_job_status(
    job_id: uuid.UUID,
    db: AsyncSession = Depends(get_db)
):
    """
    Retrieves the processing state and high-level execution aggregates of a Job.
    """
    # 1. Fetch Job from database
    stmt = select(Job).where(Job.id == job_id)
    res = await db.execute(stmt)
    job = res.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job record not found.")

    # 2. Map summary stats if Job has completed
    summary_stats = None
    if job.status == JobStatus.COMPLETED:
        stmt_summary = select(JobSummary).where(JobSummary.job_id == job_id)
        res_summary = await db.execute(stmt_summary)
        summary = res_summary.scalar_one_or_none()
        
        if summary:
            summary_stats = JobSummaryStats(
                total_spend_inr=float(summary.total_spend_inr),
                total_spend_usd=float(summary.total_spend_usd),
                anomaly_count=summary.anomaly_count,
                risk_level=summary.risk_level.value
            )

    return JobStatusResponse(
        job_id=job.id,
        status=job.status.value,
        row_count_raw=job.row_count_raw,
        row_count_clean=job.row_count_clean,
        created_at=job.created_at,
        completed_at=job.completed_at,
        summary_stats=summary_stats
    )

@router.get("/{job_id}/results", response_model=JobResultsResponse)
async def get_job_results(
    job_id: uuid.UUID,
    db: AsyncSession = Depends(get_db)
):
    """
    Fetches the granular cleaned transaction lists, anomalies, and AI executive spend summaries.
    Throws a 400 Bad Request if the Job has not finished executing.
    """
    # 1. Fetch Job
    stmt = select(Job).where(Job.id == job_id)
    res = await db.execute(stmt)
    job = res.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=404, detail="Job record not found.")

    # 2. Check lifecycle boundary
    if job.status != JobStatus.COMPLETED:
        raise HTTPException(
            status_code=400, 
            detail=f"Job results are not available. Processing is currently in {job.status.value} state."
        )

    # 3. Query cleaned transaction list
    stmt_txns = select(Transaction).where(Transaction.job_id == job_id)
    res_txns = await db.execute(stmt_txns)
    transactions = res_txns.scalars().all()

    # 4. Query Job summary
    stmt_summary = select(JobSummary).where(JobSummary.job_id == job_id)
    res_summary = await db.execute(stmt_summary)
    summary = res_summary.scalar_one_or_none()

    # 5. Extract anomalies list and compute category spend totals dynamically
    anomalies_list = []
    category_totals = {}
    cleaned_txns_list = []

    for t in transactions:
        amount_val = float(t.amount)
        
        # Aggregate category breakdowns
        category_totals[t.category] = category_totals.get(t.category, 0.0) + amount_val
        
        # Populate clean transaction model
        cleaned_txns_list.append(TransactionDetailResponse.model_validate(t))
        
        # Extract anomalies
        if t.is_anomaly:
            anomalies_list.append(
                AnomalyDetailResponse(
                    txn_id=t.txn_id or "",
                    date=t.date,
                    merchant=t.merchant,
                    amount=amount_val,
                    currency=t.currency,
                    account_id=t.account_id,
                    anomaly_reason=t.anomaly_reason or "Unknown Outlier"
                )
            )

    # 6. Map narrative summary
    narrative_summary = None
    if summary:
        narrative_summary = NarrativeSummarySchema(
            total_spend_by_currency={
                "INR": float(summary.total_spend_inr),
                "USD": float(summary.total_spend_usd)
            },
            top_merchants=summary.top_merchants,
            anomaly_count=summary.anomaly_count,
            narrative=summary.narrative,
            risk_level=summary.risk_level.value
        )

    return JobResultsResponse(
        job_id=job.id,
        filename=job.filename,
        narrative_summary=narrative_summary,
        category_breakdown=category_totals,
        anomalies=anomalies_list,
        cleaned_transactions=cleaned_txns_list
    )

@router.get("/", response_model=List[JobListItem])
async def list_jobs(
    status: Optional[JobStatus] = Query(None, description="Filter jobs by status"),
    db: AsyncSession = Depends(get_db)
):
    """
    Lists historical processing jobs, sorted with newest files first.
    """
    stmt = select(Job)
    if status:
        stmt = stmt.where(Job.status == status)
    
    stmt = stmt.order_by(Job.created_at.desc())
    res = await db.execute(stmt)
    jobs = res.scalars().all()
    
    return jobs
