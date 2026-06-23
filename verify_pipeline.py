import pandas as pd
from tasks.pipeline import clean_data, detect_anomalies

def run_verification():
    print("=== Step 1: Loading raw transactions.csv ===")
    try:
        df_raw = pd.read_csv("transactions.csv")
    except FileNotFoundError:
        print("ERROR: transactions.csv not found in the root directory!")
        return
    print(f"Raw shape: {df_raw.shape}")
    
    print("\n=== Step 2: Running clean_data ===")
    df_clean = clean_data(df_raw)
    print(f"Cleaned shape: {df_clean.shape}")
    
    # Assertions to verify correctness of data cleaning
    assert not df_clean.empty, "DataFrame should not be empty after cleaning."
    assert df_clean['txn_id'].isnull().sum() == 0, "All transaction IDs must be populated (no nulls)."
    
    # Check that virtual IDs were successfully generated
    virtual_ids = df_clean[df_clean['txn_id'].str.startswith("V-TXN-", na=False)]
    print(f"Generated {len(virtual_ids)} virtual transaction IDs for missing keys.")
    assert len(virtual_ids) > 0, "Virtual IDs should have been generated for rows with missing txn_ids."
    
    # Verify casing standardizations
    assert (df_clean['currency'] == df_clean['currency'].str.upper()).all(), "Currencies must be uppercase."
    assert (df_clean['status'] == df_clean['status'].str.upper()).all(), "Statuses must be uppercase."
    
    # Verify missing category mapping
    uncategorised_rows = df_clean[df_clean['category'] == 'Uncategorised']
    print(f"Found {len(uncategorised_rows)} rows set to 'Uncategorised'.")
    assert len(uncategorised_rows) > 0, "Missing categories should default to 'Uncategorised'."

    print("\n=== Step 3: Running detect_anomalies ===")
    df_anomalies = detect_anomalies(df_clean)
    print(f"Final processed shape: {df_anomalies.shape}")
    
    anomaly_count = df_anomalies['is_anomaly'].sum()
    print(f"Total anomalies flagged: {anomaly_count}")
    
    # Verify anomaly properties
    flagged = df_anomalies[df_anomalies['is_anomaly']]
    assert len(flagged) > 0, "Should detect anomalies in the test dataset."
    
    print("\nFlagged Outliers:")
    for idx, row in flagged.iterrows():
        print(
            f"- ID: {row['txn_id']} | "
            f"Account: {row['account_id']} | "
            f"Merchant: {row['merchant']} | "
            f"Amount: {row['currency']} {row['amount']:.2f} | "
            f"Reason: {row['anomaly_reason']}"
        )
        
    print("\n=== Pipeline Verification Successful! ===")

if __name__ == "__main__":
    run_verification()
