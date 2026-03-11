# NOTE: Removed gevent/eventlet due to conflict with asyncio in XTS WebSocket
# Using threading mode instead for Flask-SocketIO compatibility

from flask import Flask, render_template, request, session, redirect, url_for, send_from_directory
from flask_socketio import SocketIO, emit
from db_manager import SupabaseManager
from config import Config
import json
import threading
import asyncio
import requests
import time
from xts_api_client.xts_connect import XTSConnect
from xts_api_client.market_data_socket import MDSocket_io
from master_fetcher import sync_master_data
import prices  # Required for price handling

def segment_to_id(seg):
    return prices.segment_to_id(seg)

# --- XTS CORE (Merged from xts_manager.py) ---

# --- XTS CORE PATCH ---
def fixed_connect(self, headers=None, transports='websocket', namespaces=None, socketio_path='/apimarketdata/socket.io', verify=False, **kwargs):
    """Patch to fix 'multiple values for headers' error in XTS library."""
    if headers is None:
        headers = {'Authorization': self.token, 'User-Agent': 'python-requests/2.31.0'}
    
    try:
        # Use explicit keywords to avoid positional conflicts in MDSocket_io/socketio
        return self.sid_connect(headers=headers, transports=transports, namespaces=namespaces, socketio_path=socketio_path, verify=verify, **kwargs)
    except Exception as e:
        print(f"[XTS Patch] Connect Error: {e}")
        raise e

# Apply patch if necessary
if hasattr(MDSocket_io, 'connect'):
    MDSocket_io.sid_connect = MDSocket_io.connect # Save original
    MDSocket_io.connect = fixed_connect


class WrapperSocketClient:
    def __init__(self, on_connect=None, on_message=None):
        self.on_connect_callback = on_connect
        self.on_message_callback = on_message

    def on_connect(self):
        if self.on_connect_callback: self.on_connect_callback()

    def on_message(self, data):
        if self.on_message_callback: self.on_message_callback(data)
        
    def on_error(self, data):
        # Only print if it's not a common timeout
        if "timeout" not in str(data).lower():
            print(f"[XTS Socket Error] {data}")

    def on_disconnect(self):
        print("[XTS Socket] Disconnected")

    def __getattr__(self, name):
        if name.startswith('on_'):
            return self.on_message
        raise AttributeError(f"'{type(self).__name__}' object has no attribute '{name}'")

class XTSManager:
    def __init__(self):
        self.interactive_xts, self.market_data_xts = None, None
        self.interactive_token, self.market_data_token, self.user_id, self.soc = None, None, None, None

    def login_interactive(self):
        base_url = Config.INTERACTIVE_BASE_URL.split('/doc/')[0] if Config.INTERACTIVE_BASE_URL else ""
        self.interactive_xts = XTSConnect(apiKey=Config.INTERACTIVE_API_KEY, secretKey=Config.INTERACTIVE_API_SECRET, source=Config.SOURCE, root=base_url)
        res = self.interactive_xts.interactive_login()
        if isinstance(res, dict) and res.get('type') == 'success':
            self.interactive_token, self.user_id = res['result']['token'], res['result']['userID']
            print(f"XTS Interactive Login: {self.user_id}")
        return res

    def login_market_data(self):
        base_url = Config.MARKET_DATA_BASE_URL.split('/doc/')[0] if Config.MARKET_DATA_BASE_URL else ""
        self.market_data_xts = XTSConnect(apiKey=Config.MARKET_DATA_API_KEY, secretKey=Config.MARKET_DATA_API_SECRET, source=Config.SOURCE, root=base_url)
        if hasattr(self.market_data_xts, '_routes'):
            for k, v in self.market_data_xts._routes.items():
                if '/apimarketdata' in str(v): self.market_data_xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
        res = self.market_data_xts.marketdata_login()
        if isinstance(res, dict) and res.get('type') == 'success':
            self.market_data_token = res['result']['token']
            print("XTS Market Data Login: Success")
        return res

    def get_master_data(self, segment_list):
        if not self.market_data_token: return {"type": "error", "message": "No Login"}
        url = f"{Config.MARKET_DATA_BASE_URL.rstrip('/')}/apibinarymarketdata/instruments/master"
        headers = {"Authorization": self.market_data_token, "Content-Type": "application/json"}
        try:
            resp = requests.post(url, headers=headers, json={"exchangeSegmentList": [str(s) for s in segment_list]})
            return resp.json() if resp.status_code == 200 else {"type": "error", "message": resp.text}
        except Exception as e: return {"type": "error", "message": str(e)}

    def init_socket(self, on_connect=None, on_message=None):
        soc_client = WrapperSocketClient(on_connect, on_message)
        self.soc = MDSocket_io(self.market_data_token, self.user_id, Config.MARKET_DATA_BASE_URL, soc_client)
        # Force JSON via properties
        try:
            self.soc.publishFormat = 'JSON'
            self.soc.broadcastMode = False
        except: pass
        
        def run_sock():
            path = '/apibinarymarketdata/socket.io'
            print(f"[XTS] WebSocket thread initialized.", flush=True)
            
            while True:
                try:
                    # Check if already connected via the internal sid/connected state
                    is_connected = False
                    try: 
                        if hasattr(self.soc, 'sid') and self.soc.sid: is_connected = True
                    except: pass
                    
                    if not is_connected:
                        print(f"[XTS] Attempting WebSocket Connection to {path}...", flush=True)
                        loop = asyncio.new_event_loop()
                        asyncio.set_event_loop(loop)
                        # Use the patched connect
                        loop.run_until_complete(self.soc.connect(socketio_path=path, transports='websocket'))
                        print("[XTS] Socket connected, entering wait loop...", flush=True)
                        loop.run_until_complete(self.soc.wait())
                        print("[XTS] Socket wait loop terminated!", flush=True)
                    else:
                        time.sleep(10) # Already connected, just wait
                except Exception as e:
                    print(f"[XTS Socket Error] {e}. Retrying in 5s...", flush=True)
                    time.sleep(5)

        threading.Thread(target=run_sock, daemon=True).start()

    def get_ohlc(self, segment, instrument_id, start_time, end_time, compression):
        if not self.market_data_xts: return {"type": "error", "message": "No Market Data Session"}
        try:
            return self.market_data_xts.get_ohlc(
                exchangeSegment=int(segment),
                exchangeInstrumentID=int(instrument_id),
                startTime=start_time,
                endTime=end_time,
                compressionValue=compression
            )
        except Exception as e:
            return {"type": "error", "message": str(e)}

# --- APP LAYOUT ---

app = Flask(__name__, static_folder='.', static_url_path='')
app.config['SECRET_KEY'] = 'rcg_secret_key'
app.json.sort_keys = False
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading')
xts, db = XTSManager(), SupabaseManager()
# --- SHARED STATE FROM prices.py ---
import prices

@socketio.on('connect')
def handle_connect():
    print(f"[SocketIO] Client connected. Total ticks so far: {prices.tick_counter}", flush=True)
    # Sync latest data - Use prices module's data
    with prices.buffer_lock:
        for iid, pkt in prices.latest_data.items():
            emit('market_data', pkt)

ws_msg_count = 0
def on_market_message(data):
    # print(f"[XTS Socket] Msg: {str(data)[:100]}...", flush=True)
    prices.on_market_data(data, source='WS')

@app.route('/')
def index():
    return app.send_static_file('index.html')

@app.route('/login', methods=['POST'])
def login():
    data = request.json
    if data.get('username') == 'ITC3171' and data.get('password') == 'Rising@11':
        session['user'] = 'ITC3171'
        return {"type": "success"}
    return {"type": "error"}, 401

@app.route('/logout')
def logout():
    session.pop('user', None)
    return redirect('/')

@app.route('/search')
def search():
    if 'user' not in session: return {"type": "error"}, 401
    results = db.search_instruments(request.args.get('query', ''))
    return {"type": "success", "result": [{
        'ExchangeSegment': r['exchange_segment'], 'ExchangeInstrumentID': r['exchange_instrument_id'],
        'Description': r['description'], 'display_name': r.get('display_name', ''),
        'CompanyName': r['name'], 'Series': r['series'],
        'InstrumentType': r['instrument_type'],
        'Label': 'SPOT' if r['exchange_segment'] in ['NSECM', 'BSECM'] else 
                 ('OPT' if (r.get('option_type') or 0) > 0 else 'FUT')
    } for r in results]}

@app.route('/subscribe', methods=['POST'])
def subscribe():
    if 'user' not in session: return {"type": "error"}, 401
    instr = request.json
    db.add_to_watchlist({
        'user_id': session['user'],
        'exchangeSegment': instr['exchangeSegment'], 
        'exchangeInstrumentID': instr['exchangeInstrumentID'], 
        'description': instr.get('display_name', '')
    })
    try:
        # Ensure correct types for XTS
        xts_instr = [{
            'exchangeSegment': int(instr['exchangeSegment']),
            'exchangeInstrumentID': int(instr['exchangeInstrumentID'])
        }]
        prices.subscribe(xts, xts_instr)
    except Exception as e:
        print(f"XTS Subscription Error: {e}")
    return {"type": "success"}

@app.route('/watchlist')
def get_watchlist():
    if 'user' not in session: return {"type": "error"}, 401
    items = db.get_watchlist(user_id=session['user'])
    return {"status": "success", "result": items}

@app.route('/watchlist/remove', methods=['POST'])
def remove_from_watchlist():
    if 'user' not in session: return {"type": "error"}, 401
    instr = request.json
    success = db.remove_from_watchlist(
        exchange_segment=instr['exchangeSegment'],
        exchange_instrument_id=instr['exchangeInstrumentID'],
        user_id=session['user']
    )
    if success:
        return {"status": "success"}
    return {"status": "error", "message": "Failed to remove item"}, 500

@app.route('/options/expiries')
def get_option_expiries():
    if 'user' not in session: return {"type": "error"}, 401
    scrip = request.args.get('scrip')
    if not scrip: return {"type": "error", "message": "Missing scrip"}, 400
    expiries = db.get_expiries(scrip)
    return {"status": "success", "result": expiries}

@app.route('/options/chain')
def get_option_chain():
    print(f"[OptionChain] Request received for {request.args.get('scrip')} - {request.args.get('expiry')}", flush=True)
    if 'user' not in session: return {"type": "error"}, 401
    scrip = request.args.get('scrip')
    expiry = request.args.get('expiry')
    if not scrip or not expiry: return {"type": "error", "message": "Missing params"}, 400
    
    chain = db.get_option_chain(scrip, expiry)
    
    # Auto-subscribe to all instruments in the chain for live updates
    if chain and xts.market_data_xts:
        xts_instruments = [{
            'exchangeSegment': segment_to_id(item['exchange_segment']),
            'exchangeInstrumentID': int(item['exchange_instrument_id'])
        } for item in chain]
        
        # Add underlying too
        utok = request.args.get('underlying_token')
        useg = request.args.get('underlying_segment')
        if utok and useg:
            xts_instruments.append({'exchangeSegment': segment_to_id(useg), 'exchangeInstrumentID': int(utok)})

        def do_sub():
            prices.subscribe(xts, xts_instruments)
                
        threading.Thread(target=do_sub, daemon=True).start()
        
    return {"status": "success", "result": chain}


def on_xts_connect():
    prices.on_xts_connect(xts, db, socketio)

@app.route('/ohlc')
def get_ohlc():
    # Fallback for dev/testing if session is missed
    if 'user' not in session and request.remote_addr != '127.0.0.1': 
        return {"type": "error", "message": "Unauthorized"}, 401
    seg = request.args.get('segment', 'NSECM')
    iid = request.args.get('id')
    comp = int(request.args.get('compression', 1))
    
    from datetime import datetime, timedelta
    now = datetime.now()
    
    # Optional historical date parameter (YYYY-MM-DD)
    date_str = request.args.get('date')
    if date_str:
        try:
            # Parse provided date and set end to market close of that day
            end = datetime.strptime(date_str, "%Y-%m-%d")
            end = end.replace(hour=15, minute=30, second=0, microsecond=0)
        except Exception as e:
            print(f"[OHLC] Invalid date param {date_str}: {e}")
            return {"type": "error", "message": "Invalid date format"}, 400
    else:
        # --- TIME WARP DETECTION (Jainam/XTS Replay Fix) ---
        # Many XTS simulator accounts replay Feb 2016 data in Feb 2026.
        # We check if 'now' is 2026 and adjust to match the server's history.
        offset = timedelta(0)
        if now.year == 2026:
            # Apply observed offset for XTS replay data
            offset = timedelta(days=3652)
            print(f"[OHLC] 2026 Detected. Applying 3652-day offset for XTS Replay.", flush=True)
        adj_now = now - offset
        # If after market hours, set end to today's close
        market_close = adj_now.replace(hour=15, minute=30, second=0, microsecond=0)
        if adj_now > market_close:
            end = market_close
        else:
            end = adj_now
        
    start = end - timedelta(days=15) # Fetch 15 days of server-relative history
    
    # Format: 'Feb 24 2016 09:15:00'
    start_str = start.strftime('%b %d %Y %H:%M:%S')
    # Map segment string to ID
    seg_id = segment_to_id(seg)
    
    # Format: 'Feb 24 2016 09:15:00' (This format is confirmed working for XTS OHLC)
    start_str = start.strftime('%b %d %Y %H:%M:%S')
    end_str = end.strftime('%b %d %Y %H:%M:%S')
    
    print(f"[OHLC] Start: {start_str} | End: {end_str} | Seg: {seg_id}", flush=True)
    res = xts.get_ohlc(seg_id, iid, start_str, end_str, compression=comp) 
    
    # If still empty, try to fetch only "Today" (server-relative) with same format
    if res.get('type') == 'success' and not res.get('result', {}).get('dataReponse'):
        print(f"[OHLC] 15-day history empty for {iid}. Trying single-day (Today) fetch...", flush=True)
        today_start = adj_now.replace(hour=9, minute=15, second=0).strftime('%b %d %Y %H:%M:%S')
        res = xts.get_ohlc(seg_id, iid, today_start, end_str, compression=comp)

    # Final debug logging
    if res.get('type') == 'success':
        data = res.get('result', {}).get('dataReponse', '')
        print(f"[OHLC] Response: {res.get('description')} | Data Len: {len(data)}", flush=True)
        if not data:
            print(f"[OHLC] WARNING: Still empty after trying {end_str}", flush=True)
    else:
        print(f"[OHLC] Error: {res.get('description')}", flush=True)
        
    return res

@app.route('/test_ohlc')
def test_ohlc():
    seg = request.args.get('seg', 'NSECM')
    iid = request.args.get('id', '2885')
    
    from datetime import datetime, timedelta
    end = datetime.now().replace(hour=15, minute=30, second=0)
    start = end - timedelta(days=2)
    
    s_id = segment_to_id(seg)
    res = xts.get_ohlc(s_id, iid, start.strftime('%b %d %Y %H:%M:%S'), end.strftime('%b %d %Y %H:%M:%S'), 1)
    return res

@app.route('/check_sync')
def check_sync():
    return {"needed": db.should_sync_master()}

@app.route('/start_sync', methods=['POST'])
def start_sync():
    def run_sync():
        def cb(seg, step, pc, msg): socketio.emit('sync_progress', {'segment': seg, 'step': step, 'percent': pc, 'message': msg})
        try: sync_master_data(xts, progress_callback=cb)
        except Exception as e: socketio.emit('sync_progress', {'step': 'error', 'message': str(e)})
    threading.Thread(target=run_sync, daemon=True).start()
    return {"status": "started"}

# --- PRE MARKET INTEGRATION ---
from premarket import premarket
premarket.set_dependencies(xts, db)

@app.route('/premarket/data')
def get_premarket_data():
    mode = request.args.get('mode', 'static')
    return premarket.fetch_all(mode=mode)

@app.route('/premarket/history')
def get_premarket_history():
    if 'user' not in session: return {"type": "error"}, 401
    date_str = request.args.get('date')
    if not date_str: return {"error": "Missing date"}, 400
    
    # Check if date is today
    today = time.strftime('%Y-%m-%d')
    if date_str == today:
        return premarket.fetch_all(mode='static')
        
    hist = db.get_premarket_history(date_str)
    if hist:
        return hist
    return {"error": "No data found for this date"}, 404

# --- STRADDLE WATCH INTEGRATION ---
from straddle_manager import StraddleManager
straddle = StraddleManager(xts, db)
# NOTE: Scheduler will be started after XTS login in __main__

@app.route('/straddle/config')
def get_straddle_config():
    """Returns dropdown options."""
    return straddle.get_dropdown_config()

@app.route('/straddle/start', methods=['POST'])
def start_straddle_automation():
    if not straddle.running:
        straddle.start_scheduler()
        return {"status": "started", "message": "Straddle Automation Started Successfully."}
    return {"status": "already_running", "message": "Automation is already active."}

@app.route('/straddle/run_now', methods=['POST'])
def run_straddle_now():
    """Manually triggers the capture logic for all strategies immediately."""
    threading.Thread(target=straddle.execute_all_strategies, daemon=True).start()
    return {"status": "triggered", "message": "Manual Capture Triggered"}

@app.route('/straddle/matrix', methods=['GET'])
def get_straddle_matrix():
    """Returns matrix data for a specific strategy or ALL tables."""
    table_name = request.args.get('strategy')
    symbol = request.args.get('symbol')
    if not table_name: return {"error": "Missing strategy name"}, 400
    
    # Mapping from logical strategy to physical table
    STRATEGY_MAP = {
        "nifty_weekly1": "nifty_weekly",
        "nifty_weekly2": "nifty_weekly",
        "nifty_weekly3": "nifty_weekly",
        "nifty_weekly4": "nifty_weekly",
        "sensex_weekly1": "sensex_weekly",
        "sensex_weekly2": "sensex_weekly",
        "sensex_weekly3": "sensex_weekly",
        "sensex_weekly4": "sensex_weekly",
        "nifty_monthly": "nse_monthly",
        "banknifty_monthly": "nse_monthly",
        "stocks_monthly": "nse_monthly",
        "sensex_monthly": "bse_monthly"
    }

    try:
        all_data = []
        
        # Determine which PHYSICAL tables to query
        tables_to_query = set()
        if table_name == 'ALL':
             for s in straddle.STRATEGIES:
                 if s in STRATEGY_MAP:
                     tables_to_query.add(STRATEGY_MAP[s])
        else:
            if table_name in STRATEGY_MAP:
                tables_to_query.add(STRATEGY_MAP[table_name])
            else:
                 tables_to_query.add(table_name)

        print(f"[Matrix] Querying tables: {tables_to_query} for Symbol: {symbol}", flush=True)

        for t in tables_to_query:
            try:
                query = db.client.table(t).select("*")
                if symbol:
                    query = query.eq('symbol', symbol)
                res = query.order('id', desc=True).limit(500).execute()
                if res.data:
                    all_data.extend(res.data)
            except Exception as e:
                print(f"[Matrix] Error querying table {t}: {e}")
        
        return {"data": all_data}
    except Exception as e:
        print(f"Error in get_straddle_matrix: {e}")
        return {"error": str(e)}, 500



if __name__ == '__main__':
    # --- CSV SYNC ---
    try:
        from sync_expiry_csv import sync_expiry_details
        sync_expiry_details()
    except Exception as e:
        print(f"[Server] CSV Sync failed on startup: {e}")

    print("[Server] Logging in to XTS...")
    xts.login_interactive()
    xts.login_market_data()
    
    # Start price polling threads
    # Start price polling threads using MarketData logic (prices.py)
    # Start price polling threads using MarketData logic (prices.py)
    prices.start_batch_emitter(socketio)
    threading.Thread(target=prices.index_polling_thread, args=(xts, socketio), daemon=True).start()
    threading.Thread(target=prices.polling_thread, args=(xts, db, socketio), daemon=True).start()
    
    # Start straddle scheduler AFTER XTS is initialized
    print("[Server] Starting Straddle Manager...")
    straddle.start_scheduler()
    
    print("[Server] Starting Flask-SocketIO server on port 5001...")
    
    # Start XTS WebSocket
    print("[Server] Initializing XTS WebSocket...", flush=True)
    try:
        xts.init_socket(on_connect=on_xts_connect, on_message=on_market_message)
    except Exception as e:
        print(f"[Server] CRITICAL: XTS Socket Initialization Failed: {e}")
    
    # This should now start without blocking
    socketio.run(app, host='0.0.0.0', port=5001, debug=False, use_reloader=False, allow_unsafe_werkzeug=True)
