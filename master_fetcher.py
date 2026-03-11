import pandas as pd
import io
import json
import os
import time
# from xts_manager import XTSManager
from db_manager import SupabaseManager
from config import Config

def parse_line_robust(line):
    if not line or '|' not in line: return None
    cols = line.split('|')
    col_count = len(cols)
    if col_count < 14: return None
    
    try:
        # Common 14 columns
        data = {
            "exchange_segment": str(cols[0]),
            "exchange_instrument_id": int(float(cols[1])),
            "instrument_type": int(float(cols[2])),
            "name": str(cols[3]),
            "description": str(cols[4]),
            "series": str(cols[5]),
            "name_with_series": str(cols[6]),
            "instrument_id_xts": int(float(cols[7])),
            "price_band_high": float(cols[8]) if cols[8] else 0.0,
            "price_band_low": float(cols[9]) if cols[9] else 0.0,
            "freeze_qty": int(float(cols[10])) if cols[10] else 0,
            "tick_size": float(cols[11]) if cols[11] else 0.0,
            "lot_size": int(float(cols[12])) if cols[12] else 0,
            "multiplier": int(float(cols[13])) if cols[13] else 0,
        }
        
        # Segment specific logic based on column count
        # XTS columns can vary slightly by vendor. We try to map the most common patterns.
        if col_count >= 22 and cols[0] in ["NSECM", "BSECM"]: # Equity
            data.update({
                "display_name": cols[14], "isin": cols[15],
                "price_numerator": int(float(cols[16])) if cols[16] else 1,
                "price_denominator": int(float(cols[17])) if cols[17] else 1,
                "detailed_description": cols[18],
            })
        elif col_count >= 21 and cols[0] in ["NSEFO", "BSEFO", "MCXFO"]: # F&O
            # For Futures (21 cols) or Options (23+ cols)
            data.update({
                "underlying_instrument_id": int(float(cols[14])) if cols[14] else 0,
                "underlying_index_name": cols[15],
                "contract_expiration": cols[16],
            })
            if col_count >= 19:
                # In many XTS versions, Strike is Col 17 and OptionType is Col 18
                try:
                    data["strike_price"] = float(cols[17]) if cols[17] else 0.0
                    data["option_type"] = int(float(cols[18])) if cols[18] else 0
                except: pass
            
            # Map display name (usually near the end)
            if col_count == 21: data["display_name"] = cols[17]
            elif col_count >= 22: data["display_name"] = cols[19]
            
        return data
    except Exception as e:
        # print(f"Parse Error on line: {line[:50]}... -> {e}")
        return None

def sync_master_data(xts, progress_callback=None):
    segments = ["NSECM", "NSEFO", "NSECD", "BSECM", "BSEFO", "BSECD", "MCXFO"]
    db = SupabaseManager()
    
    if progress_callback: progress_callback("System", "init", 0, "Connecting to XTS...")
    xts.login_market_data()
    
    total_segments = len(segments)
    total_uploaded = 0
    
    for i, segment in enumerate(segments):
        msg = f"Fetching {segment}..."
        print(msg)
        if progress_callback:
            progress_callback(segment, "fetch", int((i/total_segments)*100), msg)
            
        res = xts.get_master_data([segment])
        if res.get('type') == 'success':
            csv_text = res.get('result', '')
            lines = csv_text.strip().split('\n')
            
            records = []
            for line in lines:
                rec = parse_line_robust(line)
                if rec: records.append(rec)
            
            print(f"Parsed {len(records)}/{len(lines)} for {segment}")
            
            if records:
                if progress_callback:
                    progress_callback(segment, "upload", int((i/total_segments)*100), f"Uploading {len(records)} records...")
                
                df = pd.DataFrame(records)
                db.upsert_instruments(df)
                total_uploaded += len(records)
                
                if progress_callback:
                    progress_callback(segment, "complete", 100, f"Synced {len(records)} records.")
        else:
            print(f"Error {segment}: {res.get('message')}")

    db.cleanup_expired_instruments()
    db.mark_sync_complete()
    if progress_callback:
        progress_callback("System", "done", 100, f"Total {total_uploaded:,} instruments synced.")
    return total_uploaded

if __name__ == "__main__":
    sync_master_data()
