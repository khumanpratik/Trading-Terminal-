
import asyncio
import threading
import time
from datetime import datetime, timedelta, time as dt_time
import json

# Define the automation schedule
AUTOMATION_RUN_TIMES = [
    dt_time(9, 15),
    dt_time(9, 20), dt_time(9, 30),
    dt_time(10, 0), dt_time(10, 30),
    dt_time(11, 0), dt_time(11, 30),
    dt_time(12, 0), dt_time(12, 30),
    dt_time(13, 0), dt_time(13, 30),
    dt_time(14, 0), dt_time(14, 30),
    dt_time(15, 0), dt_time(15, 15),
    dt_time(15, 30)
]

STRATEGIES = [
    "nifty_weekly1", "nifty_weekly2", "nifty_weekly3", "nifty_weekly4",
    "sensex_weekly1", "sensex_weekly2", "sensex_weekly3", "sensex_weekly4",
    "nifty_monthly", "banknifty_monthly", "sensex_monthly", "stocks_monthly"
]

STOCKS_TO_WATCH = ["RELIANCE", "HDFCBANK", "ICICIBANK", "SBIN", "TCS", "INFY", "KOTAKBANK", "BHARTIARTL"]

class StraddleManager:
    STRATEGIES = STRATEGIES # Expose global to instance

    def __init__(self, xts_manager, db_manager):
        self.xts = xts_manager
        self.db = db_manager
        self.running = False
        self.latest_schedule = {} # cache for today's expiry setup
        self.segment_map = {'NSECM': 1, 'NSEFO': 2, 'NSECD': 3, 'BSECM': 11, 'BSEFO': 12, 'BSECD': 13, 'MCXFO': 51}

    def start_scheduler(self):
        """Starts the background thread checking for run times."""
        self.running = True
        threading.Thread(target=self._run_loop, daemon=True).start()
        print("[StraddleManager] Scheduler started.")

    def _run_loop(self):
        # 1. Load Strategy Schedule for Today (non-blocking)
        try:
            self._load_todays_schedule()
        except Exception as e:
            print(f"[StraddleManager] Warning: Could not load schedule on startup: {e}")

        while self.running:
            now = datetime.now()
            current_time = now.time().replace(second=0, microsecond=0)

            # Check if current time matches any scheduled run time
            if current_time in AUTOMATION_RUN_TIMES:
                print(f"[StraddleManager] !!! MATCH TRIGGER !!! {current_time}. Launching capture cluster...", flush=True)
                # We use a separate thread for the execution block to keep the loop free
                threading.Thread(target=self.execute_all_strategies, daemon=True).start()
                time.sleep(60) # Prevent multiple executions in the same minute
            
            time.sleep(1)

    def _load_todays_schedule(self):
        """Fetches today's row from the Matrix-style 'expiry_details' table."""
        today = datetime.now().strftime('%Y-%m-%d')
        try:
            if not self.db.client: return
            res = self.db.client.table('expiry_details').select("*").eq('Date', today).execute()
            if res.data:
                self.latest_schedule = res.data[0]
                print(f"[StraddleManager] Loaded expiry matrix for today ({today}).")
            else:
                print(f"[StraddleManager] Warning: No entry found for {today} in expiry_details.")
                self.latest_schedule = {}
        except Exception as e:
            print(f"[StraddleManager] Error loading expiry_details: {e}", flush=True)
            self.latest_schedule = {}

    def execute_all_strategies(self):
        """Spins up a thread pool to capture all 12 strategy columns (indices + stocks) simultaneously."""
        self._load_todays_schedule()
        
        if not self.latest_schedule:
            print("[StraddleManager] No schedule entry for today. Aborting capture.")
            return

        tasks = []
        for strategy_name in STRATEGIES:
            expiry_date = self.latest_schedule.get(strategy_name)
            if not expiry_date or str(expiry_date).lower() in ['nan', 'none', '']:
                print(f"[StraddleManager] SKIPPING {strategy_name} -> No expiry date found in DB.", flush=True)
                continue

            if "stocks" in strategy_name:
                for stock_symbol in STOCKS_TO_WATCH:
                    tasks.append((strategy_name, stock_symbol, expiry_date))
            else:
                symbol = "NIFTY"
                if "banknifty" in strategy_name: symbol = "BANKNIFTY"
                elif "sensex" in strategy_name: symbol = "SENSEX"
                tasks.append((strategy_name, symbol, expiry_date))

        print(f"[StraddleManager] Found {len(tasks)} tasks to capture for {datetime.now().strftime('%H:%M:%S')}", flush=True)
        
        from concurrent.futures import ThreadPoolExecutor
        # Reduced max_workers to 4 to prevent socket saturation/timeouts
        with ThreadPoolExecutor(max_workers=4) as executor:
            for task in tasks:
                executor.submit(self._process_strategy, *task)

    def _process_strategy(self, table_name, symbol, expiry_date):
        """Pinpoint math logic for ATM straddles. Supports Index & Stock specific strike increments."""
        try:
            def format_dt(d_str):
                if not d_str: return d_str
                d_str = str(d_str).strip()
                for fmt in ("%d-%b-%Y", "%d-%b-%y", "%Y-%m-%d", "%d-%m-%Y"):
                    try:
                        dt_obj = datetime.strptime(d_str, fmt)
                        return dt_obj.strftime("%d-%b-%Y")
                    except: continue
                return d_str

            # 0. Normalize Expiry Date (Ensures 4-digit year for lookups)
            expiry_date_norm = format_dt(expiry_date)

            # 1. Get Spot Price
            exchange = "BSECM" if symbol == "SENSEX" else "NSECM"
            spot_price = self._get_live_price(exchange, symbol)
            if not spot_price:
                 print(f"[Capture Err] No Spot for {symbol}", flush=True)
                 return

            # 2. RESOLVE Base ATM
            base_atm = self._find_nearest_strike(symbol, expiry_date_norm, spot_price)
            if not base_atm:
                print(f"[Capture Err] Could not find ATM strike for {symbol} {expiry_date_norm}")
                return

            # 3. Calculate Synthetic Future (SPOT + CE - PE) at Base ATM
            ce_ltp_base = self._get_option_price(symbol, expiry_date_norm, base_atm, "CE")
            pe_ltp_base = self._get_option_price(symbol, expiry_date_norm, base_atm, "PE")

            if ce_ltp_base is None or pe_ltp_base is None:
                print(f"[Capture Err] missing options for {symbol} {base_atm}")
                return

            synthetic_fut = spot_price + ce_ltp_base - pe_ltp_base
            
            # 4. Resolve TRUE ATM (Final strike centered on the synthetic future)
            true_atm = self._find_nearest_strike(symbol, expiry_date_norm, synthetic_fut)
            
            # 5. Fetch Final Prices
            ce_ltp, pe_ltp = ce_ltp_base, pe_ltp_base
            if true_atm != base_atm:
                ce_ltp = self._get_option_price(symbol, expiry_date_norm, true_atm, "CE")
                pe_ltp = self._get_option_price(symbol, expiry_date_norm, true_atm, "PE")

            if ce_ltp is None or pe_ltp is None: 
                print(f"[Capture Err] Could not fetch final prices for {symbol} {true_atm}")
                return

            straddle_price = ce_ltp + pe_ltp
            
            straddle_price = ce_ltp + pe_ltp
            
            # Map strategy name to Consolidated Table Name
            target_table = table_name
            if "nifty_weekly" in table_name: target_table = "nifty_weekly"
            elif "sensex_weekly" in table_name: target_table = "sensex_weekly"
            elif table_name in ["nifty_monthly", "stocks_monthly", "banknifty_monthly"]: target_table = "nse_monthly"
            elif table_name == "sensex_monthly": target_table = "bse_monthly"

            # 6. Log to DB
            self._log_to_db(target_table, {
                "date_str": datetime.now().strftime('%d-%m-%Y'),
                "time_str": datetime.now().strftime('%H:%M'),
                "remaining_days": self._calculate_days_left(expiry_date_norm),
                "expiry_date": expiry_date_norm,
                "symbol": symbol,
                "spot_price": spot_price,
                "synthetic_fut": synthetic_fut,
                "atm_strike": int(true_atm),
                "ce_price": ce_ltp,
                "pe_price": pe_ltp,
                "straddle_price": straddle_price
            })

            print(f"Logged {table_name}: {symbol} {true_atm} ATM -> {straddle_price}")

        except Exception as e:
            print(f"Error processing {table_name}: {e}")

    def _get_live_price(self, exchange, symbol):
        """Fetches live LTP for a given symbol (Index or Stock)."""
        mapping = {"NIFTY": 26000, "SENSEX": 26065, "BANKNIFTY": 26001}
        token = mapping.get(symbol)
        seg_id = self.segment_map.get(exchange, 1)
        
        if not token:
            res = self.db.client.table('instruments').select("exchange_instrument_id").eq('name', symbol).eq('exchange_segment', exchange).limit(1).execute()
            if res.data:
                token = res.data[0]['exchange_instrument_id']
            else:
                return None
        
        try:
            instruments = [{'exchangeSegment': seg_id, 'exchangeInstrumentID': token}]
            res = self.xts.market_data_xts.get_quote(instruments, xtsMessageCode=1501, publishFormat='JSON')
            if res.get('type') == 'success':
                list_quotes = res['result'].get('listQuotes', [])
                if list_quotes:
                    data = json.loads(list_quotes[0])
                    return float(data.get('LastTradedPrice') or data.get('IndexValue') or 0)
        except Exception as e:
            print(f"Error fetching live price for {symbol}: {e}", flush=True)
        return None

    def _find_nearest_strike(self, symbol, expiry, target_price):
        """Queries the database to find the strike price closest to target_price for the given instrument."""
        try:
            expiry_clean = expiry.replace("-", "").upper()
            
            # DBG: Print what we are looking for
            # print(f"[Strike Search] {symbol} {expiry_clean} near {target_price}")
            
            # We fetch a few strikes around the target to be efficient
            res = self.db.client.table('instruments')\
                .select("strike_price")\
                .ilike('display_name', f"{symbol}%")\
                .ilike('display_name', f"%{expiry_clean}%")\
                .execute()
            
            if not res.data:
                print(f"[Strike Discovery Fail] No instruments found for pattern: {symbol}% + %{expiry_clean}%")
                return None
            
            strikes = []
            for d in res.data:
                try:
                    if d['strike_price'] is not None:
                        strikes.append(float(d['strike_price']))
                except: continue
            
            if not strikes: 
                print(f"[Strike Discovery Fail] Instruments found but no valid strike_prices for {symbol} {expiry}")
                return None
            
            # Return strike with minimum distance to target_price
            return min(strikes, key=lambda x: abs(x - target_price))
        except Exception as e:
            print(f"[Strike Discovery Err] {symbol} {expiry}: {e}")
            return None

    def _get_option_price(self, symbol, expiry, strike, opt_type):
        """Finds the option instrument and fetches its LTP."""
        try:
            # 1. Search for the instrument in our DB or XTS
            # format: NIFTY 30JAN26 25700 CE
            # Conversion: 27-Jan-2026 -> 27JAN2026
            expiry_clean = expiry.replace("-", "").upper()
            
            res = self.db.client.table('instruments')\
                .select("exchange_segment, exchange_instrument_id")\
                .ilike('display_name', f"{symbol}%")\
                .ilike('display_name', f"%{expiry_clean}%")\
                .eq('strike_price', strike)\
                .eq('option_type', 3 if opt_type == "CE" else 4)\
                .execute()
            
            if not res.data:
                print(f"Instrument not found for {symbol} {expiry_clean} {strike} {opt_type}")
                return None
            
            instr = res.data[0]
            # 2. Fetch Price
            seg_id = self.segment_map.get(instr['exchange_segment'], instr['exchange_segment'])
            instruments = [{'exchangeSegment': seg_id, 'exchangeInstrumentID': instr['exchange_instrument_id']}]
            quote = self.xts.market_data_xts.get_quote(instruments, xtsMessageCode=1501, publishFormat='JSON')
            
            if quote.get('type') == 'success':
                list_quotes = quote['result'].get('listQuotes', [])
                if list_quotes:
                    data = json.loads(list_quotes[0])
                    return float(data.get('LastTradedPrice', 0))
                else:
                    print(f"Empty listQuotes for {symbol} {expiry_clean} {strike}")
            else:
                print(f"Quote API failed for {symbol} {expiry_clean} {strike}: {quote.get('description')}", flush=True)
        except Exception as e:
            print(f"Error fetching option price for {symbol} {expiry} {strike}: {e}")
        return None

    def _calculate_days_left(self, expiry_str):
        """Calculates TRADING days left by counting DESCENDING from Expiry to Current Date."""
        try:
            # 1. Normalize dates
            exp_date = datetime.strptime(expiry_str, "%d-%b-%Y").date()
            today = datetime.now().date()
            
            if today >= exp_date:
                return 0

            # 2. NSE/BSE Trading Holidays 2026
            holidays = {
                "2026-01-26", "2026-03-03", "2026-03-26", "2026-03-31",
                "2026-04-03", "2026-04-14", "2026-05-01", "2026-05-28",
                "2026-06-26", "2026-09-14", "2026-10-02", "2026-10-20",
                "2026-11-23", "2026-12-25"
            }

            trading_days_count = 0
            curr = exp_date
            
            # Logic: Start from Expiry and walk backwards to Today
            # Expiry Day (exp_date) is 0, so we count every trading day we hit 
            # while moving back towards today.
            while curr > today:
                # If we hit Today, we only count it if it's a trading day
                if curr.weekday() < 5 and curr.strftime('%Y-%m-%d') not in holidays:
                    # On the very first step (Expiry Day), we don't increment 
                    # because Expiry Day = 0.
                    if curr != exp_date:
                        trading_days_count += 1
                
                curr -= timedelta(days=1)
            
            # Finally, add 1 for Today if it is a trading day 
            # (to ensure Feb 17 = 5 in the 17-24 Feb sequence)
            if today.weekday() < 5 and today.strftime('%Y-%m-%d') not in holidays:
                trading_days_count += 1
                
            return trading_days_count
        except Exception as e:
            print(f"[DTE Calc Err] {e}")
            return 0

    def _log_to_db(self, table, data):
        self.db.client.table(table).insert(data).execute()

    def get_dropdown_config(self):
        """Transforms the Matrix table into Symbol/Date dropdown options with strict filtering and Newest-First sorting."""
        try:
            res = self.db.client.table('expiry_details').select("*").execute()
            config = {}
            
            def parse_date(date_str):
                if not date_str: return datetime.min
                d_str = str(date_str).strip()
                for fmt in ("%d-%b-%Y", "%d-%b-%y", "%Y-%m-%d", "%d-%m-%Y"):
                    try: return datetime.strptime(d_str, fmt)
                    except: continue
                try: return datetime.strptime(d_str.capitalize(), "%d-%b-%Y")
                except: pass
                return datetime.min

            def format_date(date_str):
                dt = parse_date(date_str)
                if dt == datetime.min: return date_str
                return dt.strftime("%d-%b-%Y")

            for row in res.data:
                for s_name in STRATEGIES:
                    expiry_date = row.get(s_name)
                    if not expiry_date or str(expiry_date).lower() in ['nan', 'none', '']: 
                        continue
                    
                    target_symbols = []
                    if "banknifty" in s_name.lower(): target_symbols = ["BANKNIFTY"]
                    elif "sensex" in s_name.lower(): target_symbols = ["SENSEX"]
                    elif "stocks" in s_name.lower(): target_symbols = STOCKS_TO_WATCH
                    elif "nifty" in s_name.lower(): target_symbols = ["NIFTY"]
                    else: continue
                    
                    formatted_expiry = format_date(expiry_date)
                    for sym in target_symbols:
                        if sym not in config: config[sym] = []
                        if not any(d['date'] == formatted_expiry for d in config[sym]):
                            config[sym].append({
                                "date": formatted_expiry,
                                "table": s_name
                            })
            
            # 2. Sort Newest to Oldest (Descending) - More useful for active monitoring
            for sym in config:
                config[sym].sort(key=lambda x: parse_date(x['date']), reverse=True)
                
            return config
        except Exception as e:
            print(f"Error transforming dropdown config: {e}")
            return {}
