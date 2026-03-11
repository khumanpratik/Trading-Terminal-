"""
Supabase Database Manager for RCG Terminal
------------------------------------------
TABLE DETAILS & SQL SCHEMA:

1. instruments table:
CREATE TABLE instruments (
    exchange_segment TEXT,
    exchange_instrument_id BIGINT PRIMARY KEY,
    instrument_type INT,
    name TEXT,
    description TEXT,
    series TEXT,
    name_with_series TEXT,
    instrument_id_xts BIGINT,
    price_band_high FLOAT,
    price_band_low FLOAT,
    freeze_qty INT,
    tick_size FLOAT,
    lot_size INT,
    multiplier INT,
    display_name TEXT,
    isin TEXT,
    price_numerator INT,
    price_denominator INT,
    detailed_description TEXT,
    underlying_instrument_id BIGINT,
    underlying_index_name TEXT,
    contract_expiration TIMESTAMP,
    strike_price FLOAT,
    option_type INT
);
CREATE INDEX idx_instr_display_name ON instruments USING gin (display_name ilike_ops);

2. watchlists table:
CREATE TABLE watchlists (
    id BIGSERIAL PRIMARY KEY,
    user_id TEXT,
    exchange_segment TEXT,
    exchange_instrument_id BIGINT,
    description TEXT,
    UNIQUE(user_id, exchange_segment, exchange_instrument_id)
);

3. orders table:
CREATE TABLE orders (
    id BIGSERIAL PRIMARY KEY,
    user_id TEXT,
    exchange_segment TEXT,
    exchange_instrument_id BIGINT,
    order_side TEXT,
    order_type TEXT,
    quantity INT,
    price FLOAT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

4. sync_status table:
CREATE TABLE sync_status (
    key TEXT PRIMARY KEY,
    last_sync_date DATE
);
"""
from supabase import create_client, Client
from config import Config
import pandas as pd
import time
import json
import math
from datetime import datetime

class SupabaseManager:
    def __init__(self):
        if not Config.SUPABASE_URL or not Config.SUPABASE_KEY:
            self.client = None
            return
        self.client: Client = create_client(Config.SUPABASE_URL, Config.SUPABASE_KEY)

    def _sanitize_record(self, record):
        """Clean NaN/Inf, strip None, and force Integers for DB compatibility."""
        int_cols = {
            "exchange_instrument_id", "instrument_type", "instrument_id_xts", 
            "freeze_qty", "lot_size", "multiplier", "underlying_instrument_id", 
            "price_numerator", "price_denominator", "option_type"
        }
        
        new_record = {}
        for k, v in record.items():
            if v is None: continue
            
            # Handle NaN/Inf
            if isinstance(v, float):
                if math.isnan(v) or math.isinf(v): continue
            
            # Force Integer mapping for DB strictness
            if k in int_cols:
                try:
                    new_record[k] = int(float(v))
                except:
                    continue # Skip if unparseable
            else:
                new_record[k] = v
                
        return new_record

    def upsert_instruments(self, df: pd.DataFrame):
        # Force re-creation of client to avoid stale connection/proxy issues
        self.client = create_client(Config.SUPABASE_URL, Config.SUPABASE_KEY)
        
        records = [self._sanitize_record(r) for r in df.to_dict('records')]
        
        try:
            batch_size = 500
            for i in range(0, len(records), batch_size):
                batch = records[i:i + batch_size]
                try:
                    self.client.table('instruments').upsert(batch).execute()
                    print(f"Uploaded batch {i//batch_size} ({len(batch)} records)")
                except Exception as e:
                    print(f"Error in batch {i//batch_size}: {e}")
                    raise e
            print(f"Total {len(records)} synced successfully.")
        except Exception as e:
            print(f"Supabase Sync Error: {e}")

    def should_sync_master(self):
        """Checks if a sync is needed today."""
        if not self.client: return False
        try:
            res = self.client.table('sync_status').select("last_sync_date").eq('key', 'master_data').execute()
            if not res.data: return True
            last_date = res.data[0]['last_sync_date']
            today = datetime.now().strftime('%Y-%m-%d')
            return last_date != today
        except: return True

    def mark_sync_complete(self):
        """Updates the last sync date to today."""
        if not self.client: return
        try:
            today = datetime.now().strftime('%Y-%m-%d')
            self.client.table('sync_status').upsert({'key': 'master_data', 'last_sync_date': today}).execute()
        except: pass

    def cleanup_expired_instruments(self):
        """Deletes instruments that have a contract_expiration date in the past."""
        if not self.client: return
        try:
            now = datetime.now().isoformat()
            # Delete records where contract_expiration is less than current time
            res = self.client.table('instruments').delete().lt('contract_expiration', now).execute()
            print(f"Cleanup: Removed expired instruments.")
            return res
        except Exception as e:
            print(f"Cleanup Error: {e}")
            return None

    def get_watchlist(self, user_id='admin'):
        if not self.client: return []
        try:
            res = self.client.table('watchlists').select("*").eq('user_id', user_id).execute()
            return res.data
        except: return []

    def add_to_watchlist(self, instr, user_id=None):
        if not self.client: return
        uid = user_id or instr.get('user_id', 'admin')
        try:
            data = {
                'user_id': uid,
                'exchange_segment': str(instr['exchangeSegment']),
                'exchange_instrument_id': int(instr['exchangeInstrumentID']),
                'description': instr.get('description', '')
            }
            # Check if exists first (since unique constraint might be missing)
            existing = self.client.table('watchlists').select("id")\
                .eq('user_id', uid)\
                .eq('exchange_segment', str(instr['exchangeSegment']))\
                .eq('exchange_instrument_id', int(instr['exchangeInstrumentID']))\
                .execute()
            
            if not existing.data:
                self.client.table('watchlists').insert(data).execute()
        except Exception as e:
            print(f"Error adding to watchlist: {e}")

    def remove_from_watchlist(self, exchange_segment, exchange_instrument_id, user_id='admin'):
        """Removes an instrument from the user's watchlist."""
        if not self.client: return False
        try:
            self.client.table('watchlists').delete().match({
                'user_id': user_id,
                'exchange_segment': str(exchange_segment),
                'exchange_instrument_id': int(exchange_instrument_id)
            }).execute()
            return True
        except Exception as e:
            print(f"Remove Watchlist Error: {e}")
            return False

    def log_order(self, order_data, user_id='admin'):
        """Logs an order attempt to Supabase."""
        if not self.client: return
        try:
            payload = {
                'user_id': user_id,
                'exchange_segment': str(order_data.get('exchangeSegment', '')),
                'exchange_instrument_id': int(order_data.get('exchangeInstrumentID', 0)),
                'order_side': order_data.get('side', ''),
                'order_type': order_data.get('type', ''),
                'quantity': int(order_data.get('quantity', 0)),
                'price': float(order_data.get('price', 0))
            }
            self.client.table('orders').insert(payload).execute()
        except Exception as e:
            print(f"Error logging order: {e}")

    def search_instruments(self, query, limit=50):
        if not self.client: return []
        try:
            # Search EXCLUSIVELY in display_name column
            res = self.client.table('instruments').select("*")\
                .ilike("display_name", f"%{query}%")\
                .limit(limit).execute()
            return res.data
        except: return []

    def get_instrument_by_id(self, segment, instrument_id):
        """Fetches a single instrument by segment and ID."""
        if not self.client: return None
        try:
            res = self.client.table('instruments').select("*")\
                .eq('exchange_segment', str(segment))\
                .eq('exchange_instrument_id', int(instrument_id))\
                .execute()
            return res.data[0] if res.data else None
        except Exception as e:
            print(f"Error fetching instrument {instrument_id}: {e}")
            return None

    def get_expiries(self, scrip_name):
        if not self.client: return []
        try:
            # Match the name exactly (e.g. NIFTY) and get distinct contract_expiration
            res = self.client.table('instruments').select("contract_expiration")\
                .eq('name', scrip_name)\
                .gt('option_type', 0)\
                .not_.is_('contract_expiration', 'null')\
                .execute()
            
            if not res.data: return []
            
            # Extract unique dates and sort
            expiries = sorted(list(set(r['contract_expiration'] for r in res.data if r['contract_expiration'])))
            return expiries
        except Exception as e:
            print(f"Error getting expiries: {e}")
            return []

    def get_option_chain(self, scrip_name, expiry):
        if not self.client: return []
        try:
            # Fetch Call and Put options for scrip and expiry
            res = self.client.table('instruments').select("*")\
                .eq('name', scrip_name)\
                .eq('contract_expiration', expiry)\
                .in_('option_type', [3, 4])\
                .order('strike_price', desc=False)\
                .execute()
            return res.data
        except Exception as e:
            print(f"Error getting option chain: {e}")
            return []

    @staticmethod
    def get_straddle_schema_sql():
        """Returns the SQL to create Straddle Watch tables in Supabase."""
        return """
        -- 1. Schedule Table
        CREATE TABLE IF NOT EXISTS strategy_schedule (
            date DATE PRIMARY KEY,
            nifty_weekly1 TEXT, nifty_weekly2 TEXT, nifty_weekly3 TEXT, nifty_weekly4 TEXT,
            sensex_weekly1 TEXT, sensex_weekly2 TEXT, sensex_weekly3 TEXT, sensex_weekly4 TEXT,
            nifty_monthly TEXT, banknifty_monthly TEXT, sensex_monthly TEXT, stocks_monthly TEXT
        );

        -- 2. Strategy Data Tables
        """ + "".join([f"""
        CREATE TABLE IF NOT EXISTS {s} (
            id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
            log_time TIMESTAMP WITH TIME ZONE DEFAULT timezone('utc'::text, now()) NOT NULL,
            date_str TEXT, time_str TEXT, remaining_days INT, expiry_date TEXT,
            symbol TEXT, spot_price FLOAT, synthetic_fut FLOAT, atm_strike INT,
            ce_price FLOAT, pe_price FLOAT, straddle_price FLOAT
        );""" for s in [
            "nifty_weekly1", "nifty_weekly2", "nifty_weekly3", "nifty_weekly4",
            "sensex_weekly1", "sensex_weekly2", "sensex_weekly3", "sensex_weekly4",
            "nifty_monthly", "banknifty_monthly", "sensex_monthly", "stocks_monthly"
        ]])

    # --- Pre-Market History Methods ---

    def save_premarket_snapshot(self, data):
        """Saves a snapshot of all 4 pre-market tables to Supabase."""
        if not self.client: return
        today = datetime.now().strftime('%Y-%m-%d')
        
        try:
            # 1. Global Markets
            gl_records = []
            for cat, items in data.get('global_markets', {}).items():
                for item in items:
                    gl_records.append({
                        'trade_date': today,
                        'category': cat,
                        'symbol': item['symbol'],
                        'name': item['name'],
                        'price': float(item['price']),
                        'change': float(item['change']),
                        'p_change': float(item['p_change']),
                        'status': item.get('status', 'Closed')
                    })
            if gl_records:
                self.client.table('global_markets_history').upsert(gl_records, on_conflict='trade_date,symbol').execute()

            # 2. OI Data
            oi_records = []
            for item in data.get('oi_data', []):
                oi_records.append({
                    'trade_date': today,
                    'symbol': item['symbol'],
                    'pcr': float(item['pcr']),
                    'max_pain': float(item['max_pain']),
                    'call_oi': float(item['call_oi']),
                    'put_oi': float(item['put_oi']),
                    'max_ce_strike': float(item['max_ce_strike']),
                    'max_pe_strike': float(item['max_pe_strike'])
                })
            if oi_records:
                self.client.table('oi_data_history').upsert(oi_records, on_conflict='trade_date,symbol').execute()

            # 3. FII/DII Data
            fii = data.get('fii_dii', {})
            if fii:
                fii_rec = {
                    'trade_date': today,
                    'fii_cash': float(fii.get('fii_cash', 0)),
                    'dii_cash': float(fii.get('dii_cash', 0)),
                    'fii_index_fut': float(fii.get('fii_index_fut', 0)),
                    'fii_index_opt': float(fii.get('fii_index_opt', 0)),
                    'fii_stock_fut': float(fii.get('fii_stock_fut', 0)),
                    'fii_stock_opt': float(fii.get('fii_stock_opt', 0))
                }
                self.client.table('fii_dii_history').upsert(fii_rec, on_conflict='trade_date').execute()

            # 4. Sectoral Indices
            sec_records = []
            for item in data.get('sectoral_indices', []):
                sec_records.append({
                    'trade_date': today,
                    'name': item['name'],
                    'last': float(item['last'] or 0),
                    'change': float(item['change'] or 0),
                    'percent_change': float(item['percent_change'] or 0),
                    'pe': float(item['pe'] or 0),
                    'pb': float(item['pb'] or 0),
                    'div_yield': float(item['div_yield'] or 0)
                })
            if sec_records:
                self.client.table('sectoral_indices_history').upsert(sec_records, on_conflict='trade_date,name').execute()
            
            print(f"[Supabase] Pre-market snapshot saved for {today}")
        except Exception as e:
            print(f"[Supabase] Error saving pre-market snapshot: {e}")

    def get_premarket_history(self, date_str):
        """Fetches pre-market snapshot for a specific date."""
        if not self.client: return None
        
        try:
            # Fetch all 4 tables for the given date
            res_gl = self.client.table('global_markets_history').select("*").eq('trade_date', date_str).execute()
            res_oi = self.client.table('oi_data_history').select("*").eq('trade_date', date_str).execute()
            res_fii = self.client.table('fii_dii_history').select("*").eq('trade_date', date_str).execute()
            res_sec = self.client.table('sectoral_indices_history').select("*").eq('trade_date', date_str).execute()
            
            if not res_gl.data and not res_oi.data and not res_fii.data and not res_sec.data:
                return None
                
            # Reconstruct the expected frontend structure
            global_markets = {}
            for row in res_gl.data:
                cat = row['category']
                if cat not in global_markets: global_markets[cat] = []
                global_markets[cat].append({
                    'symbol': row['symbol'], 'name': row['name'], 'price': row['price'],
                    'change': row['change'], 'p_change': row['p_change'], 'status': row['status']
                })
                
            fii_dii = {}
            if res_fii.data:
                row = res_fii.data[0]
                fii_dii = {
                    'fii_cash': row['fii_cash'], 'dii_cash': row['dii_cash'],
                    'fii_index_fut': row['fii_index_fut'], 'fii_index_opt': row['fii_index_opt'],
                    'fii_stock_fut': row['fii_stock_fut'], 'fii_stock_opt': row['fii_stock_opt'],
                    'date': row['trade_date']
                }
                
            return {
                'global_markets': global_markets,
                'oi_data': res_oi.data,
                'fii_dii': fii_dii,
                'sectoral_indices': res_sec.data,
                'server_date': date_str
            }
        except Exception as e:
            print(f"[Supabase] Error fetching pre-market history: {e}")
            return None

