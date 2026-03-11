import pandas as pd
import os
import sys
from datetime import datetime

# Add current directory to path so we can import db_manager
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from db_manager import SupabaseManager

CSV_PATH = r"D:\Pratik Khuman\automation\expiry_details.csv"
TABLE_NAME = "expiry_details"

def sync_expiry_details():
    """Reads local CSV and syncs to Supabase 'expiry_details' table."""
    if not os.path.exists(CSV_PATH):
        print(f"[Sync] ERROR: File not found at {CSV_PATH}")
        return

    print(f"[Sync] Starting sync: {CSV_PATH} -> Supabase:{TABLE_NAME}")
    
    try:
        # 1. Read CSV
        df = pd.read_csv(CSV_PATH)
        
        # 2. Cleanup
        df.columns = [c.strip() for c in df.columns]
        
        # Ensure 'Date' column is treated as string/date correctly
        if 'Date' not in df.columns:
            print(f"[Sync] ERROR: 'Date' column missing in CSV. Found: {list(df.columns)}")
            return

        # Convert Date to YYYY-MM-DD format for Supabase/Postgres compatibility
        try:
            df['Date'] = pd.to_datetime(df['Date'], dayfirst=True).dt.strftime('%Y-%m-%d')
        except Exception as date_err:
            print(f"[Sync] Warning: Date conversion issue: {date_err}")

        # Replace NaN with None (NULL for SQL)
        df = df.where(pd.notnull(df), None)
        
        # 3. Initialize Supabase
        db = SupabaseManager()
        if not db.client:
            print("[Sync] ERROR: Supabase client not initialized. Check .env")
            return

        # 4. Upsert Records
        records = df.to_dict('records')
        
        # Perform Upsert. Using 'Date' as the conflict target ensures we update existing rows.
        # We process in small batches to stay within Supabase limits
        batch_size = 500
        for i in range(0, len(records), batch_size):
            batch = records[i:i + batch_size]
            db.client.table(TABLE_NAME).upsert(batch, on_conflict='Date').execute()
            
        print(f"[Sync] SUCCESS: {len(records)} rows verified/updated in Supabase.")

    except Exception as e:
        print(f"[Sync] CRITICAL ERROR: {e}")

if __name__ == "__main__":
    sync_expiry_details()
