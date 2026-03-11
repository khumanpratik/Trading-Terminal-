import yfinance as yf
import pandas as pd
from datetime import datetime, timedelta, date, timezone
import threading
import time
import json
import requests
from nsepython import nse_fiidii

class PreMarketData:
    def __init__(self):
        self.lock = threading.Lock()
        self.global_indices = {
            "Indian": {
                "INDIA VIX": "^INDIAVIX",
                "Bank Nifty": "^NSEBANK"
            },
            "Asian Markets": {
                "Nikkei 225": "^N225",
                "Hang Seng": "^HSI",
                "Shanghai Composite": "000001.SS"
            },
            "European Markets": {
                "FTSE 100": "^FTSE",
                "DAX": "^GDAXI"
            },
            "US Markets": {
                "S&P 500": "^GSPC",
                "Dow Jones": "^DJI",
                "Nasdaq": "^IXIC",
                "US 10 Year Yield": "^TNX",
                "VIX S&P 500": "^VIX"
            },
            "Currency & Commodities": {
                "USD/INR": "INR=X",
                "DXY": "DX-Y.NYB",
                "Crude Oil": "CL=F",
                "Gold": "GC=F",
                "Silver": "SI=F"
            }
        }
        self.cache = {
            "global_markets": {},
            "oi_data": [],
            "fii_dii": {},
            "sectoral_indices": []
        }
        self.static_oi_data = []       # Stores the OI snapshot on server start
        self.static_global_markets = {} # Stores the snapshot on server start
        self.news_cache = []           # Stores the latest news
        
        # Pre-initialize corporate events skeleton to avoid empty UI on startup
        from datetime import date
        today = date.today()
        def get_q_label(m, y=None):
            if y is None: y = today.year
            if 4 <= m <= 6: return f"Q1 (Apr-Jun) {y}"
            if 7 <= m <= 9: return f"Q2 (Jul-Sep) {y}"
            if 10 <= m <= 12: return f"Q3 (Oct-Dec) {y}"
            return f"Q4 (Jan-Mar) {y}"
        
        curr_l = get_q_label(today.month)
        if curr_l.startswith("Q1"): n_m = 7
        elif curr_l.startswith("Q2"): n_m = 10
        elif curr_l.startswith("Q3"): n_m = 1
        else: n_m = 4
        next_l = get_q_label(n_m)
        
        self.corporate_events_cache = {
            "current_quarter": {"label": curr_l, "events": []},
            "next_quarter": {"label": next_l, "events": []},
            "server_date": today.strftime("%Y-%m-%d")
        }
        
        self.calendar_cache = {
            "current_month": {"label": today.strftime("%B %Y"), "events": []},
            "next_month": {"label": (today.replace(day=28) + timedelta(days=5)).strftime("%B %Y"), "events": []}
        }
        
        self.last_update = 0
        self.update_interval = 43200  # Sync every 12 hours (Static Daily Refresh)
        
        # New: Live Local Cache for Watchlist
        self.live_global_cache = {}
        
        # Nifty 50 Tickers for Corporate Events
        self.nifty_50 = [
            'ADANIENT.NS', 'ADANIPORTS.NS', 'APOLLOHOSP.NS', 'ASIANPAINT.NS', 'AXISBANK.NS', 
            'BAJAJ-AUTO.NS', 'BAJFINANCE.NS', 'BAJAJFINSV.NS', 'BPCL.NS', 'BHARTIARTL.NS', 
            'BRITANNIA.NS', 'CIPLA.NS', 'COALINDIA.NS', 'DIVISLAB.NS', 'DRREDDY.NS', 
            'EICHERMOT.NS', 'GRASIM.NS', 'HCLTECH.NS', 'HDFCBANK.NS', 'HDFCLIFE.NS', 
            'HEROMOTOCO.NS', 'HINDALCO.NS', 'HINDUNILVR.NS', 'ICICIBANK.NS', 'ITC.NS', 
            'INDUSINDBK.NS', 'INFY.NS', 'JSWSTEEL.NS', 'KOTAKBANK.NS', 'LTIM.NS', 
            'LT.NS', 'M&M.NS', 'MARUTI.NS', 'NTPC.NS', 'NESTLEIND.NS', 'ONGC.NS', 
            'POWERGRID.NS', 'RELIANCE.NS', 'SBILIFE.NS', 'SBIN.NS', 'SUNPHARMA.NS', 
            'TCS.NS', 'TATACONSUM.NS', 'TATAMOTORS.NS', 'TATASTEEL.NS', 'TECHM.NS', 
            'TITAN.NS', 'ULTRACEMCO.NS', 'WIPRO.NS'
        ]

        # Start Background Thread for Live Globals (Watchlist)
        def live_refresher():
            while True:
                try:
                    # Update every 60 seconds
                    data = self._fetch_global_data()
                    if data:
                        with self.lock:
                            self.live_global_cache = data
                    time.sleep(60)
                except Exception as e:
                    print(f"[Live Global Refresher] Error: {e}")
                    time.sleep(30)
                    
        threading.Thread(target=live_refresher, daemon=True).start()

        # Dependencies for Fallback
        self.xts = None
        self.db = None
        
        # Robust Session for NSE API
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://www.nseindia.com/"
        })
        self.cookies_initialized = False

    def _init_nse_session(self):
        """Initializes cookies for NSE API."""
        try:
            self.session.get("https://www.nseindia.com", timeout=10)
            self.cookies_initialized = True
            print("[PreMarket] NSE Session Cookies Initialized.", flush=True)
        except Exception as e:
            print(f"[PreMarket] Failed to init NSE session: {e}", flush=True)

    def _get_broad_market_tickers(self):
        """Fetches all EQ symbols from the database to track the entire market."""
        if not self.db or not self.db.client:
            return self.nifty_50
        
        try:
            # Fetch all symbols in NSE Equity segment (EQ series)
            res = self.db.client.table('instruments')\
                .select('name')\
                .eq('exchange_segment', 'NSECM')\
                .eq('series', 'EQ')\
                .execute()
            
            if res.data:
                symbols = sorted(list(set([f"{row['name']}.NS" for row in res.data if row['name']])))
                print(f"[PreMarket] Dynamic Ticker Loader: Found {len(symbols)} Indian Equity stocks.", flush=True)
                return symbols
            return self.nifty_50
        except Exception as e:
            print(f"[PreMarket] Error loading broad market tickers: {e}")
            return self.nifty_50

    def _capture_static_snapshot(self):
        """Fetches global markets ONCE for the Pre Market tab static view."""
        print("[PreMarket] Capturing Static Snapshot (Global + OI + FII + Sectoral)...", flush=True)
        try:
            self.static_global_markets = self._fetch_global_data()
            self.static_oi_data = self.get_oi_data() # Day start snapshot
            
            # Fetch FII/DII and Sectoral for the first time
            fii = self.get_fii_dii()
            sectoral = self._fetch_sectoral_indices()
            
            with self.lock:
                self.cache["fii_dii"] = fii
                self.cache["sectoral_indices"] = sectoral
                
            self.news_cache = self.get_market_news() # Fetch news on startup
            self.calendar_cache = self.get_economic_calendar()
            self.corporate_events_cache = self.get_quarterly_corporate_events()
            print("[PreMarket] Static Snapshot (Full) Captured.", flush=True)
        except Exception as e:
            print(f"[PreMarket] Error during static snapshot: {e}")

    def _fetch_global_data(self):
        """Internal helper to fetch data from yfinance in bulk for performance."""
        data = {}
        all_tickers = []
        for category, indices in self.global_indices.items():
            for name, ticker_symbol in indices.items():
                all_tickers.append(ticker_symbol)
        
        try:
            # Bulk download is significantly faster than individual Ticker objects
            bulk_data = yf.download(all_tickers, period="2d", interval="1d", group_by='ticker', progress=False, threads=True)
            
            for category, indices in self.global_indices.items():
                category_data = []
                for name, ticker_symbol in indices.items():
                    try:
                        # Extract ticker-specific frame
                        if len(all_tickers) > 1:
                            hist = bulk_data[ticker_symbol]
                        else:
                            hist = bulk_data
                            
                        if not hist.empty:
                            hist = hist.dropna(subset=['Close'])
                            if len(hist) >= 2:
                                prev_close = float(hist['Close'].iloc[-2])
                                curr_price = float(hist['Close'].iloc[-1])
                            elif len(hist) == 1:
                                prev_close = float(hist['Open'].iloc[-1])
                                curr_price = float(hist['Close'].iloc[-1])
                            else: continue
                                
                            change = curr_price - prev_close
                            p_change = (change / prev_close) * 100 if prev_close != 0 else 0
                            
                            category_data.append({
                                "name": name,
                                "symbol": ticker_symbol,
                                "price": round(curr_price, 2),
                                "change": round(change, 2),
                                "p_change": round(p_change, 2),
                                "status": "Live"
                            })
                    except Exception:
                        pass # Silently skip individuals in bulk failure
                
                if category_data:
                    data[category] = category_data
        except Exception as e:
            print(f"Error in bulk _fetch_global_data: {e}")
        return data

    def get_global_markets(self):
        """Returns the STATIC snapshot for Pre Market Tab."""
        if not self.static_global_markets:
            # Fallback if snapshot hasn't finished yet
            return self._fetch_global_data()
        return self.static_global_markets

    def get_live_global_markets(self):
        """Returns FRESH data for Watchlist Sidebar from cache."""
        if not self.live_global_cache:
            return self._fetch_global_data()
        return self.live_global_cache

    def set_dependencies(self, xts_manager, db_manager):
        """Injects XTS and DB Manager for fallback data fetching."""
        self.xts = xts_manager
        self.db = db_manager
        print("[PreMarket] Dependencies Injected: XTS & DB.", flush=True)
        
        # Fast Seed from Database if available
        try:
            today = datetime.now().strftime('%Y-%m-%d')
            hist = self.db.get_premarket_history(today)
            if not hist:
                yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
                hist = self.db.get_premarket_history(yesterday)
            
            if hist:
                with self.lock:
                    self.cache["fii_dii"] = hist.get('fii_dii', {})
                    self.cache["sectoral_indices"] = hist.get('sectoral_indices', [])
                    self.static_global_markets = hist.get('global_markets', {})
                    self.static_oi_data = hist.get('oi_data', [])
                print("[PreMarket] Cache seeded from Supabase history.", flush=True)
        except Exception as e:
            print(f"[PreMarket] Failed to seed from DB: {e}")

        # Trigger fresh snapshot in background
        threading.Thread(target=self._capture_static_snapshot, daemon=True).start()

    def _fetch_from_xts(self, symbol, target_expiry=None):
        """Fetch OI data directly from XTS API (1510 Snapshot)."""
        if not self.xts or not self.db or not self.xts.market_data_xts:
            return None
            
        try:
            from prices import latest_data
            
            # 1. Get Spot Price for filtering
            spot_id = "26000" if symbol == "NIFTY" else ("26065" if symbol == "SENSEX" else ("59175" if symbol == "BANKNIFTY" else None))
            spot_price = 0
            if spot_id and spot_id in latest_data:
                 p = latest_data[spot_id]
                 tick = p.get('IndexData') or p.get('MarketData') or p.get('Touchline') or {}
                 spot_price = float(tick.get('LastTradedPrice') or tick.get('IndexValue') or 0)
            
            # 2. Get Target Expiry
            if not target_expiry:
                expiries = self.db.get_expiries(symbol)
                if not expiries: return None
                target_expiry = expiries[0]
            
            t_exp_raw = str(target_expiry)
            if 'T' in t_exp_raw:
                try:
                    t_exp_raw = datetime.fromisoformat(t_exp_raw.replace('Z', '')).strftime("%d-%b-%Y")
                except: 
                    try: t_exp_raw = datetime.strptime(t_exp_raw[:10], "%Y-%m-%d").strftime("%d-%b-%Y")
                    except: pass
            elif '-' in t_exp_raw and len(t_exp_raw) >= 10:
                 try: t_exp_raw = datetime.strptime(t_exp_raw[:10], "%Y-%m-%d").strftime("%d-%b-%Y")
                 except: pass
            
            # 3. Get Option Chain from DB
            chain = self.db.get_option_chain(symbol, target_expiry)
            if not chain: return None
            
            # 4. Filter for Near ATM strikes (±10% range)
            filtered_chain = []
            if spot_price > 0:
                lower_bound = spot_price * 0.90
                upper_bound = spot_price * 1.10
                filtered_chain = [item for item in chain if lower_bound <= float(item['strike_price']) <= upper_bound]
            
            # If still too many or spot_price is 0, take up to 200
            if not filtered_chain: filtered_chain = chain[:200]
            elif len(filtered_chain) > 300: filtered_chain = filtered_chain[:300]
                
            # 5. Prepare instruments and Fetch Quotes via XTS API
            instruments = []
            strikes_map = {} 
            for item in filtered_chain:
                sid = 2 if 'NSEFO' in str(item['exchange_segment']).upper() else (12 if 'BSEFO' in str(item['exchange_segment']).upper() else 2)
                iid = int(item['exchange_instrument_id'])
                instruments.append({'exchangeSegment': sid, 'exchangeInstrumentID': iid})
                strike = float(item['strike_price'])
                if strike not in strikes_map: strikes_map[strike] = {'CE': 0, 'PE': 0}

            # Batch Fetch using get_quote (Message 1501 includes OI)
            responses = []
            chunk_size = 50
            for i in range(0, len(instruments), chunk_size):
                chunk = instruments[i:i + chunk_size]
                try:
                    # Message Code 1510 is specifically for Open Interest Snapshot
                    res = self.xts.market_data_xts.get_quote(chunk, xtsMessageCode=1510, publishFormat='JSON')
                    if res.get('type') == 'success':
                        idata = res['result'].get('listQuotes', [])
                        if isinstance(idata, str): idata = json.loads(idata)
                        responses.extend(idata)
                except Exception as e:
                    print(f"[XTS] Quote Error: {e}")

            if responses:
                print(f"[XTS] Successfully fetched {len(responses)} OI quotes for {symbol}", flush=True)

            # 6. Aggregate OI
            ce_oi_total = 0
            pe_oi_total = 0
            max_ce_oi = 0
            max_ce_strike = 0
            max_pe_oi = 0
            max_pe_strike = 0
            
            # Parse responses into a fast map
            oi_lookup = {}
            for res_str in responses:
                q = json.loads(res_str) if isinstance(res_str, str) else res_str
                iid = str(q.get('ExchangeInstrumentID') or q.get('TokenID') or q.get('Token', 0))
                
                # Check direct or inside Touchline
                oi = float(q.get('OpenInterest') or q.get('openInterest') or 0)
                if not oi and 'Touchline' in q:
                     t = q['Touchline']
                     oi = float(t.get('OpenInterest') or t.get('openInterest') or 0)
                
                oi_lookup[iid] = oi
            
            for item in filtered_chain:
                iid = str(item['exchange_instrument_id'])
                strike = float(item['strike_price'])
                otype = int(item['option_type'])
                oi = oi_lookup.get(iid, 0)
                
                if otype == 3: # CE
                    strikes_map[strike]['CE'] = oi
                    ce_oi_total += oi
                    if oi > max_ce_oi:
                        max_ce_oi = oi
                        max_ce_strike = strike
                elif otype == 4: # PE
                    strikes_map[strike]['PE'] = oi
                    pe_oi_total += oi
                    if oi > max_pe_oi:
                        max_pe_oi = oi
                        max_pe_strike = strike

            pcr = round(pe_oi_total / ce_oi_total, 2) if ce_oi_total > 0 else 0
            
            # 7. Max Pain Calculation
            losses = {}
            valid_strikes = [s for s, d in strikes_map.items() if d['CE'] > 0 or d['PE'] > 0]
            if not valid_strikes: valid_strikes = sorted(strikes_map.keys())
            
            for strike in valid_strikes:
                total_loss = 0
                for itm_strike in valid_strikes:
                    data = strikes_map[itm_strike]
                    if strike > itm_strike:
                        total_loss += (strike - itm_strike) * data['CE']
                    if strike < itm_strike:
                        total_loss += (itm_strike - strike) * data['PE']
                losses[strike] = total_loss
            
            max_pain = min(losses, key=losses.get) if losses else 0
            
            return {
                "symbol": f"{symbol} | {t_exp_raw}",
                "pcr": pcr,
                "max_pain": max_pain,
                "call_oi": ce_oi_total,
                "put_oi": pe_oi_total,
                "max_ce_strike": max_ce_strike,
                "max_pe_strike": max_pe_strike
            }
            
        except Exception as e:
            print(f"XTS Live API Error for {symbol}: {e}")
            return None

    def _fetch_nse_robust(self, symbol, target_expiry=None):
        """Robustly fetch option chain from NSE API using session-based calls."""
        try:
            if not self.cookies_initialized:
                self._init_nse_session()
            
            # Map symbol for URL
            url_sym = symbol
            if symbol == "NIFTY": url_sym = "NIFTY"
            elif symbol == "BANKNIFTY": url_sym = "BANKNIFTY"
            elif symbol == "FINNIFTY": url_sym = "FINNIFTY"
            elif symbol == "MIDCPNIFTY": url_sym = "MIDCPNIFTY"
            
            endpoint = "option-chain-indices" if symbol in ["NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY"] else "option-chain-equities"
            url = f"https://www.nseindia.com/api/{endpoint}?symbol={url_sym}"
            
            r = self.session.get(url, timeout=15)
            if r.status_code != 200:
                print(f"[NSE] API Error {r.status_code} for {symbol}", flush=True)
                return None
            
            payload = r.json()
            if not payload or 'records' not in payload: return None

            # 1. Determine target expiry string if not provided
            if not target_expiry:
                if 'filtered' in payload:
                    target_expiry = payload['filtered']['data'][0]['expiryDate']
                else:
                    target_expiry = payload['records']['expiryDates'][0]

            # Convert target_expiry to NSE format (e.g. "27-Feb-2026")
            t_exp_raw = target_expiry
            if 'T' in t_exp_raw:
                try:
                    t_exp_raw = datetime.fromisoformat(t_exp_raw).strftime("%d-%b-%Y")
                except: pass

            # 2. Filter data for target expiry
            strikes_data = [d for d in payload['records']['data'] if d['expiryDate'].upper() == t_exp_raw.upper()]
            if not strikes_data:
                # Try nearest if exact fails
                if not target_expiry and 'filtered' in payload: 
                    strikes_data = payload['filtered']['data']
                else: 
                    return None

            ce_oi = sum(d['CE']['openInterest'] for d in strikes_data if 'CE' in d)
            pe_oi = sum(d['PE']['openInterest'] for d in strikes_data if 'PE' in d)
            pcr = round(pe_oi / ce_oi, 2) if ce_oi > 0 else 0

            losses = {}
            max_ce_oi = -1
            max_ce_strike = 0
            max_pe_oi = -1
            max_pe_strike = 0

            for row in strikes_data:
                strike = row['strikePrice']
                if 'CE' in row:
                    oi = row['CE']['openInterest']
                    if oi > max_ce_oi:
                        max_ce_oi = oi
                        max_ce_strike = strike
                if 'PE' in row:
                    oi = row['PE']['openInterest']
                    if oi > max_pe_oi:
                        max_pe_oi = oi
                        max_pe_strike = strike

                # Max Pain Calc
                total_loss = 0
                for inner_row in strikes_data:
                    itm_strike = inner_row['strikePrice']
                    if 'CE' in inner_row:
                        total_loss += max(0, strike - itm_strike) * inner_row['CE']['openInterest']
                    if 'PE' in inner_row:
                        total_loss += max(0, itm_strike - strike) * inner_row['PE']['openInterest']
                losses[strike] = total_loss
            
            max_pain = min(losses, key=losses.get) if losses else 0
            
            return {
                "symbol": f"{symbol} | {t_exp_raw}", 
                "pcr": pcr, 
                "max_pain": max_pain,
                "call_oi": ce_oi, 
                "put_oi": pe_oi,
                "max_ce_strike": max_ce_strike, 
                "max_pe_strike": max_pe_strike
            }
        except Exception as e:
            print(f"[NSE] Robust Fetch Error for {symbol}: {e}")
            return None

    def _calculate_metrics(self, symbol, target_expiry=None):
        """Wrapper for OI calculation with multiple sources."""
        # Try NSE Robust first for Nifty and other NSE indices
        if symbol in ["NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY"]:
            res = self._fetch_nse_robust(symbol, target_expiry)
            if res: return res
        
        # If NSE fails or for SENSEX, try XTS (XTS is excellent for SENSEX)
        res_xts = self._fetch_from_xts(symbol, target_expiry)
        if res_xts: return res_xts
        
        # Final fallback to Moneycontrol for nearest expiry
        if not target_expiry:
             return self._fetch_from_mc(symbol)
        
        return None

    def _fetch_from_mc(self, symbol):
        """Final fallback: Scrape from Moneycontrol."""
        try:
            import requests
            from bs4 import BeautifulSoup
            # Mapping symbols for MC
            search_terms = []
            if symbol == "NIFTY": search_terms = ["NIFTY"]
            elif symbol == "BANKNIFTY": search_terms = ["BANK NIFTY", "BANKNIFTY"]
            elif symbol == "SENSEX": search_terms = ["SENSEX"]
            
            if not search_terms: return None
            
            url = "https://www.moneycontrol.com/stocks/fno/marketstats/pcr/index.php?opttyp=index"
            headers = {"User-Agent": "Mozilla/5.0"}
            r = requests.get(url, headers=headers, timeout=10)
            soup = BeautifulSoup(r.text, 'html.parser')
            table = soup.find('table', {'class': 'mctable1'})
            if not table: return None
            
            for row in table.find_all('tr'):
                row_text = row.text.upper()
                if any(term in row_text for term in search_terms):
                    cols = row.find_all('td')
                    if len(cols) < 4: continue
                    p_oi = float(cols[1].text.replace(',', ''))
                    c_oi = float(cols[2].text.replace(',', ''))
                    pcr = float(cols[3].text)
                    return {
                        "symbol": f"{symbol} | Current", "pcr": pcr, "max_pain": 0,
                        "call_oi": c_oi * 1000000, "put_oi": p_oi * 1000000,
                        "max_ce_strike": 0, "max_pe_strike": 0
                    }
        except: pass
        return None

    def get_oi_data(self):
        """Fetches Real OI Data for multiple expiries of major indices."""
        results = []
        # Support Multi-Expiry for ALL major indices
        target_symbols = ["NIFTY", "SENSEX", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY"]
        
        for main_sym in target_symbols:
            try:
                expiries = self.db.get_expiries(main_sym) if self.db else []
                # Fetch top 3-4 expiries to give a broad market view
                target_expiries = expiries[:4] if main_sym in ["NIFTY", "BANKNIFTY", "SENSEX"] else expiries[:2]
                
                if not target_expiries: # Fallback for nearest
                    m = self._calculate_metrics(main_sym)
                    if m: results.append(m)
                    continue

                for exp in target_expiries:
                    m = self._calculate_metrics(main_sym, target_expiry=exp)
                    if m: 
                        results.append(m)
                    else:
                        print(f"[OI] Failed to fetch {main_sym} for {exp}")

            except Exception as e:
                print(f"[OI] Error in multi-expiry loop for {main_sym}: {e}")

        return results

    def get_fii_dii(self):
        """Fetches Real FII/DII Data in Value (Crores) from NSE Cash and Archives."""
        try:
            import requests
            import io
            import pandas as pd
            from nsepython import nse_fiidii
            from datetime import datetime, timedelta

            fii_net, dii_net = 0, 0
            date_str = datetime.now().strftime("%d-%b-%Y")
            
            # 1. Fetch Cash Market Data (Today/Latest)
            try:
                cash_data = nse_fiidii()
                if hasattr(cash_data, 'to_dict'):
                    records = cash_data.to_dict('records')
                    for item in records:
                        cat = str(item.get('category', '')).upper()
                        if 'FII' in cat or 'FPI' in cat:
                            fii_net = float(item.get('netValue', 0))
                            date_str = item.get('date', date_str)
                        elif 'DII' in cat:
                            dii_net = float(item.get('netValue', 0))
                elif isinstance(cash_data, list):
                    for item in cash_data:
                        cat = str(item.get('category', '')).upper()
                        if 'FII' in cat or 'FPI' in cat:
                            fii_net = float(item.get('netValue', 0))
                            date_str = item.get('date', date_str)
                        elif 'DII' in cat:
                            dii_net = float(item.get('netValue', 0))
            except Exception as e:
                print(f"[FII] Cash Data Error: {e}")

            # 2. Fetch Derivatives Data (In Crores) from NSE Archives
            idx_fut, idx_opt, stk_fut, stk_opt = 0, 0, 0, 0
            headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"}
            found_deriv = False
            
            # Check last 5 days for the most recent archival update
            for i in range(5):
                dt = (datetime.now() - timedelta(days=i)).strftime("%d-%b-%Y")
                url = f"https://archives.nseindia.com/content/fo/fii_stats_{dt}.xls"
                try:
                    r = requests.get(url, headers=headers, timeout=12)
                    if r.status_code == 200:
                        try:
                            # Parse HTML/XLS
                            dfs = pd.read_html(io.BytesIO(r.content))
                            df = dfs[0]
                        except:
                            df = pd.read_excel(io.BytesIO(r.content))
                        
                        # Match rows exactly to avoid sub-total confusion
                        for _, row in df.iterrows():
                            item = str(row[0]).upper().strip() if not pd.isna(row[0]) else ""
                            # We want the AGGREGATE row usually labeled "INDEX FUTURES" (not Nifty only)
                            if item == "INDEX FUTURES":
                                # Col 2 is Buy Value, Col 4 is Sell Value in Crores
                                idx_fut = float(row[2]) - float(row[4])
                            elif item == "INDEX OPTIONS":
                                idx_opt = float(row[2]) - float(row[4])
                            elif item == "STOCK FUTURES":
                                stk_fut = float(row[2]) - float(row[4])
                            elif item == "STOCK OPTIONS":
                                stk_opt = float(row[2]) - float(row[4])
                        
                        print(f"[FII] Successfully imported Derivatives in CRORES for {dt}")
                        found_deriv = True
                        break
                except Exception as e:
                    continue

            # 3. Fallback to Contract-based calculation if archives are down
            if not found_deriv:
                print("[FII] Falling back to Contract OI estimates...")
                try:
                    from nsepython import get_fao_participant_oi
                    for i in range(5):
                        d_str = (datetime.now() - timedelta(days=i)).strftime("%d-%m-%Y")
                        try:
                            df_oi = get_fao_participant_oi(d_str)
                            if df_oi is not None and not df_oi.empty:
                                fii_row = df_oi[df_oi.iloc[:, 0].astype(str).str.contains('FII', na=False, case=False)]
                                if not fii_row.empty:
                                    v = fii_row.iloc[0].tolist()
                                    idx_fut = float(v[1]) - float(v[2])
                                    idx_opt = (float(v[5]) + float(v[6])) - (float(v[7]) + float(v[8]))
                                    stk_fut = float(v[3]) - float(v[4])
                                    stk_opt = (float(v[9]) + float(v[10])) - (float(v[11]) + float(v[12]))
                                    break
                        except: pass
                except: pass

            return {
                "fii_cash": round(fii_net, 2), "dii_cash": round(dii_net, 2),
                "fii_index_fut": round(idx_fut, 2), "fii_index_opt": round(idx_opt, 2),
                "fii_stock_fut": round(stk_fut, 2), "fii_stock_opt": round(stk_opt, 2),
                "date": date_str
            }
        except Exception as e:
            print(f"[FII] Critical Error: {e}")
            return {"fii_cash": 0, "dii_cash": 0, "fii_index_fut": 0, "fii_index_opt": 0, "fii_stock_fut": 0, "fii_stock_opt": 0, "date": datetime.now().strftime("%d-%b-%Y")}

    def _fetch_sectoral_indices(self):
        """Fetches Sectoral Indices from NSE API using nsepython's nsefetch."""
        try:
            from nsepython import nsefetch
            url = "https://www.nseindia.com/api/allIndices"
            data = nsefetch(url)
            
            if data and isinstance(data, dict):
                indices = data.get('data', [])
                
                # List of target sectoral indices to capture
                sector_list = [
                    "NIFTY AUTO", "NIFTY BANK", "NIFTY FINANCIAL SERVICES",
                    "NIFTY FINANCIAL SERVICES 25/50", "NIFTY FMCG", "NIFTY IT", 
                    "NIFTY MEDIA", "NIFTY METAL", "NIFTY PHARMA", "NIFTY PSU BANK", 
                    "NIFTY PRIVATE BANK", "NIFTY REALTY", "NIFTY HEALTHCARE INDEX", 
                    "NIFTY CONSUMER DURABLES", "NIFTY OIL & GAS"
                ]
                
                results = []
                for idx in indices:
                    name = idx.get('index')
                    if name in sector_list:
                        results.append({
                            "name": name,
                            "last": idx.get('last'),
                            "change": idx.get('variation'),
                            "percent_change": idx.get('percentChange'),
                            "pe": idx.get('pe'),
                            "pb": idx.get('pb'),
                            "div_yield": idx.get('dy')
                        })
                return results
                
        except Exception as e:
            print(f"Error fetching Sectoral Indices with nsefetch: {e}")
        return []

    def get_market_news(self):
        """Fetches financial news categorized into 4 bucket with strict today-only filtering."""
        all_categorized_news = []
        
        # Optimized Buckets with active tickers and high-probability search terms
        buckets = {
            "Indian": ["India", "Breaking News India", "India Top Stories"],
            "Global": ["World News", "Global Breaking News", "International Headlines"],
            "Indian Markets": ["^NSEI", "^BSESN", "RELIANCE.NS", "HDFCBANK.NS", "INR=X", "Nifty outlook", "Indian Stock Market news", "IPO News India"],
            "Global Markets": ["^GSPC", "^DJI", "^IXIC", "NVDA", "GC=F", "CL=F", "Global Market Sentiment", "US stock market outlook"]
        }
        
        # Use a more robust today comparison
        # Get UTC time and Local Time (India is +5:30)
        from datetime import timezone, timedelta
        now_utc = datetime.now(timezone.utc)
        ist_time = now_utc + timedelta(hours=5, minutes=30)
        today_ist = ist_time.date()
        
        seen_titles = set()
        
        for region, search_queries in buckets.items():
            for query in search_queries:
                try:
                    # Fetch using ticker if it's a symbol, otherwise use search
                    if query.startswith('^') or '.' in query or '=' in query:
                        ticker = yf.Ticker(query)
                        raw_items = ticker.news
                    else:
                        search = yf.Search(query, news_count=15)
                        raw_items = search.news
                        
                    if not raw_items: continue
                    
                    for raw_item in raw_items:
                        item = raw_item.get('content', raw_item)
                        title = item.get('title')
                        
                        if title and title not in seen_titles:
                            # Strict Today Filter (handling both IST and UTC overlaps)
                            pub_date = item.get('pubDate') or item.get('providerPublishTime')
                            article_date = None
                            article_ts = 0
                            
                            try:
                                if isinstance(pub_date, str):
                                    # ISO: '2026-02-18T10:30:00Z'
                                    dt = datetime.strptime(pub_date.split('.')[0].replace('Z', ''), '%Y-%m-%dT%H:%M:%S')
                                    # Convert to UTC-aware then to IST
                                    dt = dt.replace(tzinfo=timezone.utc)
                                    article_date = (dt + timedelta(hours=5, minutes=30)).date()
                                    article_ts = int(dt.timestamp())
                                elif isinstance(pub_date, (int, float)):
                                    dt = datetime.fromtimestamp(pub_date, tz=timezone.utc)
                                    article_date = (dt + timedelta(hours=5, minutes=30)).date()
                                    article_ts = int(pub_date)
                            except:
                                continue
                                
                            # STRICT RULE: Must be Today in IST
                            if article_date != today_ist:
                                continue
                                
                            seen_titles.add(title)
                            link = item.get('canonicalUrl', {}).get('url') or item.get('link')
                            
                            all_categorized_news.append({
                                "region": region,
                                "title": title,
                                "source": item.get('provider', {}).get('displayName') or item.get('publisher') or "Source",
                                "link": link,
                                "time": article_ts,
                                "type": item.get('contentType', 'STORY'),
                                "thumbnail": item.get('thumbnail', {}).get('resolutions', [{}])[0].get('url') if item.get('thumbnail') else None
                            })
                except Exception as e:
                    print(f"Error fetching {region} for query {query}: {e}")

        # Final sort for overall freshness
        all_categorized_news.sort(key=lambda x: x['time'] or 0, reverse=True)
        return all_categorized_news


    def fetch_all(self, mode='static'):
        """
        Aggregates all Pre-Market Data.
        mode='static': Returns static global markets (morning snapshot).
        mode='live': Returns fresh global markets (for watchlist).
        """
        metrics = {
            "global_markets": {},
            "oi_data": [],
            "fii_dii": {},
            "sectoral_indices": [],
            "news": [],
            "calendar": [],
            "corporate_events": {},
            "server_date": datetime.now().strftime("%Y-%m-%d")
        }
        
        # Determine global markets source based on mode
        if mode == 'live':
             metrics["global_markets"] = self.get_live_global_markets()
        else:
             metrics["global_markets"] = self.static_global_markets

        # Snapshot Refresh Logic - Triggered every 12 hours
        now = time.time()
        if now - self.last_update > self.update_interval:
            # Trigger background refresh only if not already updating
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Triggering Non-Blocking Snapshot Refresh...", flush=True)
            
            def run_bg_refresh():
                try:
                    global_m = self._fetch_global_data()
                    fii_d = self.get_fii_dii()
                    oi_d = self.get_oi_data()
                    sectoral = self._fetch_sectoral_indices()
                    news = self.get_market_news()
                    
                    # Update calendar and corporate events pools
                    new_cal = self.get_economic_calendar()
                    new_corp = self.get_quarterly_corporate_events()
                    
                    with self.lock: # Ensure thread safety during cache flip
                        self.cache["fii_dii"] = fii_d
                        self.cache["oi_data"] = oi_d
                        self.cache["sectoral_indices"] = sectoral
                        self.news_cache = news
                        
                        # Populate STATIC caches if they are empty (first load of the day)
                        if not self.static_oi_data:
                            self.static_oi_data = oi_d
                        if not self.static_global_markets:
                            self.static_global_markets = global_m
                        
                        self.calendar_cache = new_cal
                        self.corporate_events_cache = new_corp
                        self.last_update = time.time()
                    
                    print("[PreMarket] Background Refresh Complete.", flush=True)
                    
                    # AUTO-SAVE to DB for History
                    if self.db:
                        save_metrics = {
                            "global_markets": global_m,
                            "oi_data": oi_d,
                            "fii_dii": fii_d,
                            "sectoral_indices": sectoral,
                            "news": news,
                            "calendar": new_cal,
                            "corporate_events": new_corp,
                            "server_date": datetime.now().strftime("%Y-%m-%d")
                        }
                        self.db.save_premarket_snapshot(save_metrics)
                except Exception as e:
                    print(f"[PreMarket] Background Refresh Error: {e}")

            threading.Thread(target=run_bg_refresh, daemon=True).start()
            self.last_update = now # Immediate lock

        # Always return cache to keep UI responsive
        # If mode is 'static', we use the morning snapshots for OI and Global markets
        metrics["oi_data"] = self.static_oi_data if mode == 'static' else self.cache.get("oi_data", [])
        metrics["fii_dii"] = self.cache.get("fii_dii", {})
        metrics["sectoral_indices"] = self.cache.get("sectoral_indices", [])
        metrics["news"] = self.news_cache
        metrics["calendar"] = self.calendar_cache
        metrics["corporate_events"] = self.corporate_events_cache
        metrics["global_markets"] = self.static_global_markets if mode == 'static' else self.get_live_global_markets()

        return metrics

    def get_economic_calendar(self):
        """Fetches Economic Calendar for Current and Next Month from Trading Economics."""
        try:
            import requests
            from bs4 import BeautifulSoup
            from datetime import date, datetime, timedelta
            import calendar
            
            today = date.today()
            if today.month == 12:
                next_month, next_year = 1, today.year + 1
            else:
                next_month, next_year = today.month + 1, today.year
                
            curr_month_label = today.strftime("%B %Y")
            next_month_date = today.replace(day=28) + timedelta(days=5) 
            next_month_label = next_month_date.strftime("%B %Y")
            
            calendar_data = {
                "current_month": {"label": curr_month_label, "events": []},
                "next_month": {"label": next_month_label, "events": []}
            }
            
            # Use slugs for country-specific URLs to bypass global truncation
            COUNTRY_MAP = {
                'US': 'united-states', 'IN': 'india'
            }
            
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                "Cookie": "calendar-importance=3; TE_USER_ID=test;"
            }

            seen_events = set() # To avoid duplicates if an event shows up in two places

            for symbol, slug in COUNTRY_MAP.items():
                try:
                    # Fetching full 2-month range for this country
                    d1 = today.strftime("%Y-%m-%d")
                    _, last_day_next = calendar.monthrange(next_year, next_month)
                    d2 = date(next_year, next_month, last_day_next).strftime("%Y-%m-%d")
                    
                    url = f"https://tradingeconomics.com/{slug}/calendar?d1={d1}&d2={d2}"
                    r = requests.get(url, headers=headers, timeout=15)
                    if r.status_code != 200: continue
                    
                    soup = BeautifulSoup(r.text, 'html.parser')
                    table = soup.find('table', {'id': 'calendar'})
                    if not table: continue
                    
                    rows = table.find_all('tr')
                    current_date_str = ""
                    for row in rows:
                        cls = row.get('class', [])
                        if 'thead' in cls or 'hidden-head' in cls or row.find('th'):
                            text = row.get_text(strip=True)
                            for kw in ["Actual", "Consensus", "Forecast", "Previous"]:
                                if kw in text: text = text.split(kw)[0].strip()
                            if str(today.year) in text or str(next_year) in text:
                                current_date_str = text
                            continue
                        
                        if not row.has_attr('data-id'): continue
                        
                        try:
                            cols = row.find_all('td', recursive=False)
                            if len(cols) < 5: continue
                            
                            # Impact check
                            impact = 'Low'
                            span_impact = cols[0].find('span')
                            if span_impact:
                                cl_list = span_impact.get('class', [])
                                if 'calendar-date-3' in cl_list: impact = 'High'
                                elif 'calendar-date-2' in cl_list: impact = 'Medium'
                            
                            if impact != 'High': continue 
                            
                            time_raw = cols[0].get_text(strip=True)
                            event_name = cols[2].get_text(strip=True)
                            
                            # Deduplicate
                            event_key = f"{current_date_str}|{time_raw}|{symbol}|{event_name}"
                            if event_key in seen_events: continue
                            seen_events.add(event_key)

                            try:
                                dt_obj = datetime.strptime(current_date_str, "%A %B %d %Y")
                            except:
                                try:
                                    dt_obj = datetime.strptime(f"{current_date_str} {today.year}", "%A %B %d %Y")
                                except: continue
                            
                            time_ist, final_dt = time_raw, dt_obj
                            if ':' in time_raw:
                                try:
                                    base_time = datetime.strptime(time_raw, "%I:%M %p")
                                    combined_dt = datetime.combine(dt_obj.date(), base_time.time())
                                    ist_dt = combined_dt + timedelta(hours=5, minutes=30)
                                    time_ist, final_dt = ist_dt.strftime("%I:%M %p"), ist_dt
                                except: pass
                            
                            if final_dt.date() < today: continue
                            
                            ev_obj = {
                                "time": time_ist, "date": final_dt.strftime("%Y-%m-%d"),
                                "currency": symbol, "event": event_name, "impact": "High",
                                "actual": cols[3].get_text(strip=True) if len(cols) > 3 else "",
                                "previous": cols[4].get_text(strip=True) if len(cols) > 4 else "",
                                "forecast": cols[6].get_text(strip=True) if len(cols) > 6 else ""
                            }
                            
                            ev_month_label = final_dt.strftime("%B %Y")
                            if ev_month_label == curr_month_label:
                                calendar_data["current_month"]["events"].append(ev_obj)
                            elif ev_month_label == next_month_label:
                                calendar_data["next_month"]["events"].append(ev_obj)
                        except: continue
                except: continue

            # Final Sort by Date & Time
            for mk in ["current_month", "next_month"]:
                calendar_data[mk]["events"].sort(key=lambda x: (x['date'], x['time']))

            return calendar_data
        except Exception as e:
            print(f"Error fetching Economic Calendar: {e}")
            return {}

    def get_quarterly_corporate_events(self):
        """Fetches earnings and dividends for the Current and Next Quarter (Indian FY)."""
        print("[PreMarket] Fetching Quarterly Corporate Events (Yahoo Finance)...", flush=True)
        from datetime import date, timedelta, datetime
        today = date.today()
        
        # Indian Financial Year Quarters: Q1 (Apr-Jun), Q2 (Jul-Sep), Q3 (Oct-Dec), Q4 (Jan-Mar)
        def get_q_info(m, y=None):
            if y is None: y = today.year
            if 4 <= m <= 6: return f"Q1 (Apr-Jun) {y}"
            if 7 <= m <= 9: return f"Q2 (Jul-Sep) {y}"
            if 10 <= m <= 12: return f"Q3 (Oct-Dec) {y}"
            # For Q4, if we are in Jan-Mar, the year is already the correct financial year end year
            # But usually labels use the calendar year.
            return f"Q4 (Jan-Mar) {y}"

        q_curr_label = get_q_info(today.month)
        
        # Determine Next Quarter Label with correct Year increment
        next_q_y = today.year
        if q_curr_label.startswith("Q1"): next_q_m = 7
        elif q_curr_label.startswith("Q2"): next_q_m = 10
        elif q_curr_label.startswith("Q3"): 
            next_q_m = 1
            next_q_y = today.year + 1
        else: next_q_m = 4 # Q4 -> Q1
        
        q_next_label = get_q_info(next_q_m, next_q_y)
        
        events = {
            "current_quarter": {"label": q_curr_label, "events": []},
            "next_quarter": {"label": q_next_label, "events": []}
        }
        
        lock = threading.Lock()

        # BROAD FALLBACK: Fetch from NSE Events API for bulk data
        try:
            from nsepython import nse_events
            print("[PreMarket] Fetching NSE Corporate Events Fallback...", flush=True)
            df_events = nse_events()
            if df_events is not None and not df_events.empty:
                for idx, row in df_events.iterrows():
                    try:
                        sym = str(row.get('symbol', ''))
                        purpose = str(row.get('purpose', '')).upper()
                        # Use 'date' if 'exDate' is missing (common in nse_events)
                        e_date_str = str(row.get('date', row.get('exDate', '')))
                        
                        # Parse date
                        e_dt = None
                        for fmt in ['%d-%b-%Y', '%Y-%m-%d', '%d-%m-%Y']:
                            try:
                                e_dt = datetime.strptime(e_date_str, fmt).date()
                                break
                            except: continue
                        
                        if e_dt and e_dt >= today:
                            e_q_label = get_q_info(e_dt.month, e_dt.year)
                            ev_type = "Action"
                            if "DIVIDEND" in purpose: ev_type = "Dividend"
                            elif "RESULTS" in purpose: ev_type = "Earnings"
                            elif "SPLIT" in purpose: ev_type = "Split"
                            elif "BONUS" in purpose: ev_type = "Bonus"
                            elif "FUND RAISING" in purpose or "FUNDRAISING" in purpose: ev_type = "Fundraising"
                            elif "BOARD MEETING" in purpose or "MATTERS" in purpose or "OTHER BUSINESS" in purpose: ev_type = "Board Meet"
                            
                            # Use bm_desc for more details if available
                            desc = str(row.get('bm_desc', purpose))
                            if not desc or desc == 'nan': desc = purpose

                            ev_obj = {
                                "symbol": sym, "date": e_dt.strftime("%Y-%m-%d"),
                                "type": ev_type, "title": f"{purpose[:35]}",
                                "details": desc, "impact": "High" if ev_type in ["Earnings", "Split", "Bonus", "Fundraising"] else "Medium"
                            }
                            
                            with lock:
                                if e_q_label == q_curr_label:
                                    # Avoid duplicates
                                    if not any(e['symbol'] == sym and e['date'] == ev_obj['date'] for e in events["current_quarter"]["events"]):
                                        events["current_quarter"]["events"].append(ev_obj)
                                elif e_q_label == q_next_label:
                                    if not any(e['symbol'] == sym and e['date'] == ev_obj['date'] for e in events["next_quarter"]["events"]):
                                        events["next_quarter"]["events"].append(ev_obj)
                    except: continue
                print(f"[PreMarket] NSE Fallback found {len(df_events)} potential events.", flush=True)
        except Exception as e:
            print(f"[PreMarket] NSE Events Fallback Error: {e}")

        def process_ticker(ticker_symbol):
            try:
                # Modest jitter 
                import random
                time.sleep(random.uniform(0.1, 0.4))
                sym = ticker_symbol.replace('.NS', '')
                
                # Check if already found via NSE
                with lock:
                    if any(e['symbol'] == sym for e in events["current_quarter"]["events"]) or \
                       any(e['symbol'] == sym for e in events["next_quarter"]["events"]):
                        return

                tk = yf.Ticker(ticker_symbol)
                found = False
                # ... [Rest of Yahoo logic follows but wrapped in try/except 401 handling]
                try:
                    cal = tk.calendar
                    if cal and 'Earnings Date' in cal:
                        for ed in cal['Earnings Date']:
                            if isinstance(ed, (date, datetime)):
                                ed_date = ed if isinstance(ed, date) else ed.date()
                                if ed_date >= today:
                                    e_q_label = get_q_info(ed_date.month, ed_date.year)
                                    ev_obj = {
                                        "symbol": sym, "date": ed_date.strftime("%Y-%m-%d"),
                                        "type": "Earnings", "title": f"Qtr Results: {sym}",
                                        "details": f"Est. EPS: {cal.get('Earnings Average', 'N/A')}",
                                        "impact": "High"
                                    }
                                    with lock:
                                        if e_q_label == q_curr_label:
                                            events["current_quarter"]["events"].append(ev_obj)
                                        elif e_q_label == q_next_label:
                                            events["next_quarter"]["events"].append(ev_obj)
                                    found = True
                except Exception as e:
                    if "401" in str(e): raise e

                try:
                    actions = tk.actions
                    if not actions.empty:
                        future_actions = actions[actions.index.date >= today]
                        for dt_idx, row in future_actions.iterrows():
                            dt_date = dt_idx.date()
                            e_q_label = get_q_info(dt_date.month, dt_date.year)
                            if row['Dividends'] > 0:
                                ev_obj = {
                                    "symbol": sym, "date": dt_date.strftime("%Y-%m-%d"),
                                    "type": "Dividend", "title": f"Dividend: {sym}",
                                    "details": f"Amount: ₹{row['Dividends']}", "impact": "Medium"
                                }
                                with lock:
                                    if e_q_label == q_curr_label:
                                        events["current_quarter"]["events"].append(ev_obj)
                                    elif e_q_label == q_next_label:
                                        events["next_quarter"]["events"].append(ev_obj)
                                found = True
                            if row['Stock Splits'] > 0:
                                ev_obj = {
                                    "symbol": sym, "date": dt_date.strftime("%Y-%m-%d"),
                                    "type": "Action", "title": f"Stock Split: {sym}",
                                    "details": f"Ratio: {row['Stock Splits']}", "impact": "High"
                                }
                                with lock:
                                    if e_q_label == q_curr_label:
                                        events["current_quarter"]["events"].append(ev_obj)
                                    elif e_q_label == q_next_label:
                                        events["next_quarter"]["events"].append(ev_obj)
                                found = True
                except Exception as e:
                    if "401" in str(e): raise e
                
                if found:
                    print(f"[PreMarket] Found Yahoo events for {sym}", flush=True)
            except Exception as e:
                # Silent 401s to keep log clean
                if "401" not in str(e):
                    print(f"[PreMarket] Error processing {ticker_symbol}: {e}")

        from concurrent.futures import ThreadPoolExecutor
        # Load all symbols for market-wide tracking
        tickers_to_scan = self._get_broad_market_tickers()
        
        # Priority scan for Nifty 50
        print(f"[PreMarket] Starting Priority Scan for Nifty 50...", flush=True)
        with ThreadPoolExecutor(max_workers=3) as executor:
            executor.map(process_ticker, self.nifty_50)
            
        print(f"[PreMarket] Priority Scan Complete. Found {len(events['current_quarter']['events'])} local events.", flush=True)
        
        def bg_market_scan():
            try:
                batch_size = 10
                # Filter out Nifty 50 from broad scan
                remaining = [t for t in tickers_to_scan if t not in self.nifty_50]
                print(f"[PreMarket] Starting Background Broad Market Scan for {len(remaining)} symbols...", flush=True)
                
                with ThreadPoolExecutor(max_workers=2) as executor:
                    for i in range(0, len(remaining), batch_size):
                        batch = remaining[i:i+batch_size]
                        executor.map(process_ticker, batch)
                        time.sleep(10) # Heavy delay between batches
                
                print("[PreMarket] Background Broad Market Scan Finished.", flush=True)
            except Exception as e:
                print(f"[PreMarket] Background Scan Thread Crashed: {e}")
        
        threading.Thread(target=bg_market_scan, daemon=True).start()

        # Sort and return
        events["current_quarter"]["events"].sort(key=lambda x: x['date'])
        events["next_quarter"]["events"].sort(key=lambda x: x['date'])
        
        print(f"[PreMarket] Market-Wide Quarterly Sync Complete. Found {len(events['current_quarter']['events'])} in {q_curr_label}, {len(events['next_quarter']['events'])} in {q_next_label}", flush=True)
        return events

premarket = PreMarketData()
