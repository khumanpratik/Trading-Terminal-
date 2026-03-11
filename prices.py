import json
import time
import threading
import msgpack
from datetime import datetime

# Global dictionary to store latest ticks
# Format: {'exchangeInstrumentID': {'MarketData': {...}} or {'IndexData': {...}}}
latest_data = {}
tick_counter = 0

# Set automatically to capture dynamically added instruments
active_poll_instruments = set()

# BATCHING ENGINE: Collects ticks and emits them in chunks to reduce socket overhead
tick_buffer = []
buffer_lock = threading.Lock()

def start_batch_emitter(socketio):
    """Background thread to emit buffered ticks every 50ms."""
    def emit_loop():
        global tick_buffer
        print("[Prices] Batch Emitter Thread Started (50ms interval)", flush=True)
        while True:
            try:
                with buffer_lock:
                    if tick_buffer:
                        batch = tick_buffer[:]
                        tick_buffer = []
                        # Emit to all connected clients
                        # print(f"[Prices] Emitting batch of {len(batch)} ticks", flush=True)
                        socketio.emit('market_data', {'listQuotes': batch})
                socketio.sleep(0.05)
            except Exception as e:
                print(f"[Batch Emitter Error] {e}")
                socketio.sleep(1)
    
    threading.Thread(target=emit_loop, daemon=True).start()

def segment_to_id(segment_str):
    """Utility to map string segments to XTS integer IDs."""
    if isinstance(segment_str, int): return segment_str
    s = segment_str.upper()
    if 'NSECM' in s: return 1
    if 'NSEFO' in s: return 2
    if 'NSECD' in s: return 3
    if 'BSECM' in s: return 11
    if 'BSEFO' in s: return 12
    if 'BSECD' in s: return 13
    if 'MCXFO' in s: return 51
    return 1 # Fallback

# Diagnostics
ws_tick_count = 0
poll_tick_count = 0

def on_market_data(data, source='WS'):
    """
    Main WebSocket Callback for live ticks.
    Parses XTS binary/JSON format and emits to frontend.
    """
    global ws_tick_count, poll_tick_count, tick_counter
    try:
        parsed = None
        if isinstance(data, bytes):
            # XTS usually has 4-byte header for binary packets
            try: parsed = msgpack.unpackb(data[4:], raw=False)
            except:
                try: parsed = msgpack.unpackb(data, raw=False)
                except:
                    try: parsed = json.loads(data.decode('utf-8'))
                    except: return None
        elif isinstance(data, str):
            try: parsed = json.loads(data)
            except: return None
        elif isinstance(data, dict):
            parsed = data
        
        if not parsed:
            return None
        
        # print(f"[Prices] Parsed {source} tick: {list(parsed.keys())}")
        
        # Check for multiple formats used by XTS
        tick = parsed.get('Touchline') or parsed.get('IndexData') or parsed.get('MarketData')
        if not tick and isinstance(parsed, dict) and any(k in parsed for k in ['ExchangeInstrumentID', 'Token', 'exchangeInstrumentID']):
            tick = parsed
            
        if tick:
            try:
                # Fast instrument ID extraction
                iid = str(tick.get('ExchangeInstrumentID') or tick.get('Token') or 
                          tick.get('exchangeInstrumentID') or tick.get('token'))
                if iid == 'None' or not iid: return None
                
                # Fast Price Extraction - prioritized
                price = (tick.get('LastTradedPrice') or tick.get('IndexValue') or 
                         tick.get('LTP') or tick.get('price') or tick.get('ltp') or
                         tick.get('Close') or 0)
                
                if not price: return None
                
                # Standardize
                tick['LastTradedPrice'] = float(price)
                tick['IndexValue'] = float(price)
                tick['ExchangeInstrumentID'] = iid
                
                # Wrap
                wrapper = "MarketData"
                if iid in ['26000', '26065', '1', '26001', '26002', '59175'] or "IndexData" in parsed:
                    wrapper = "IndexData"
                
                packet = {wrapper: tick}
                latest_data[iid] = packet
                
                tick_counter += 1
                if source == 'WS': ws_tick_count += 1
                else: poll_tick_count += 1
                
                # Buffer for batching
                with buffer_lock:
                    tick_buffer.append(tick)
                    
                return packet
            except: pass
    except: pass
    return None

def index_polling_thread(xts, socketio):
    """
    Dedicated thread for Nifty/Sensex/BankNifty with correct IDs.
    Polls get_quote as a backup to WebSocket.
    """
    print("[Server] Index Polling Started (Nifty:26000, BankNifty:59175, Sensex:26065)", flush=True)
    while True:
        try:
            if xts.market_data_token:
                indices = [
                    {'exchangeSegment': 1, 'exchangeInstrumentID': 26000}, # Nifty 50
                    {'exchangeSegment': 1, 'exchangeInstrumentID': 26001}, # Bank Nifty
                    {'exchangeSegment': 1, 'exchangeInstrumentID': 26002}, # INDIA VIX
                    {'exchangeSegment': 11, 'exchangeInstrumentID': 26065} # Sensex
                ]
                try:
                    res = xts.market_data_xts.get_quote(indices, xtsMessageCode=1501, publishFormat='JSON')
                    if res and isinstance(res, dict) and res.get('type') == 'success':
                        data = res['result'].get('listQuotes', [])
                        if isinstance(data, str): data = json.loads(data)
                        for q_str in data:
                            q = json.loads(q_str) if isinstance(q_str, str) else q_str
                            on_market_data(q, source='POLL')
                except Exception as inner_e:
                    # Filter out the annoying internal library errors
                    if "response" not in str(inner_e).lower():
                        print(f"[Index Poll Call Err] {inner_e}")
            
            # Print Heartbeat every few iterations
            if tick_counter % 20 == 0:
                n = latest_data.get('26000', {}).get('IndexData', {}).get('IndexValue', 0)
                bn = latest_data.get('26001', {}).get('IndexData', {}).get('IndexValue', 0)
                vix = latest_data.get('26002', {}).get('IndexData', {}).get('IndexValue', 0)
                s = latest_data.get('26065', {}).get('IndexData', {}).get('IndexValue', 0)
                print(f"[Heartbeat] Ticks: {tick_counter} (WS:{ws_tick_count}, Poll:{poll_tick_count}) | N:{n} | BN:{bn} | VIX:{vix} | S:{s}", flush=True)
            
            time.sleep(0.1) # 100ms polling for indices (High responsiveness fallback)
        except Exception as e:
            print(f"[Index Polling Error] {e}", flush=True)
            time.sleep(1)




def polling_thread(xts, db, socketio):
    """
    Background thread to poll for common watchlist items and required indices.
    Acts as a fallback to ensure data is always fresh.
    """
    print("[Server] Watchlist Polling Thread Started.", flush=True)
    while True:
        try:
            if xts.market_data_token:
                db_items = db.get_watchlist(user_id='ITC3171')
                insts = []
                
                # 1. Add DB items
                if db_items:
                    for i in db_items:
                        try:
                            seg = i['exchange_segment']
                            sid = segment_to_id(seg)
                            insts.append({'exchangeSegment': sid, 'exchangeInstrumentID': int(i['exchange_instrument_id'])})
                        except: pass
                
                # 2. ALWAYS add major indices to ensure they are updated
                indices_to_track = [
                    {'exchangeSegment': 1, 'exchangeInstrumentID': 26000},  # NIFTY 50
                    {'exchangeSegment': 11, 'exchangeInstrumentID': 26065}, # SENSEX
                    {'exchangeSegment': 1, 'exchangeInstrumentID': 26001},  # BANKNIFTY
                    {'exchangeSegment': 1, 'exchangeInstrumentID': 26002}   # INDIA VIX
                ]
                for idx in indices_to_track:
                    if not any(x['exchangeInstrumentID'] == idx['exchangeInstrumentID'] and x['exchangeSegment'] == idx['exchangeSegment'] for x in insts):
                        insts.append(idx)
                
                # 3. Add dynamic active instruments (like Option Chain items)
                for seg, tok in list(active_poll_instruments):
                    if not any(x['exchangeInstrumentID'] == tok and x['exchangeSegment'] == seg for x in insts):
                        insts.append({'exchangeSegment': seg, 'exchangeInstrumentID': tok})
                
                if insts:
                    try:
                        # Log the attempt for debugging
                        # print(f"[Poll] Requesting {len(insts)} instruments...", flush=True)
                        res = xts.market_data_xts.get_quote(insts, xtsMessageCode=1501, publishFormat='JSON')
                        
                        if res and isinstance(res, dict) and res.get('type') == 'success':
                            qdata = res['result'].get('listQuotes', [])
                            if isinstance(qdata, str): qdata = json.loads(qdata)
                            for qitem in qdata:
                                try:
                                    q = json.loads(qitem) if isinstance(qitem, str) else qitem
                                    on_market_data(q, source='POLL')
                                except: continue
                        else:
                            # Re-login if token seems invalid or API fails
                            if res and res.get('code') in ['e-session-0002', 'e-session-0001']:
                                print("[Poll] Session expired, re-login suggested.", flush=True)
                            else:
                                pass # Silent error to avoid log bloat
                    except Exception as api_e:
                        # Gracefully handle the library's internal bugs
                        if "local variable 'response' before assignment" in str(api_e) or "response" in str(api_e).lower():
                           pass # Silent - known XTS library bug on 401/404/502
                        else:
                           print(f"[Poll API Crash] {api_e}", flush=True)

            time.sleep(1.0) # 1s Polling for watchlist fallback
        except Exception as e:
            print(f"[WATCHLIST POLL LOOP ERR] {e}", flush=True)
            time.sleep(2)

def on_xts_connect(xts, db, socketio):
    """
    Called when XTS Socket connects. Subscribes to necessary instruments.
    """
    print("[XTS Socket] Connected to Market Data Server!", flush=True)
    socketio.emit('status', {'connected': True})
    
    # Auto-subscribe for the main user
    db_items = db.get_watchlist(user_id='ITC3171')
    insts = []
    if db_items:
        for i in db_items:
            try:
                sid = i.get('exchange_instrument_id')
                seg = i.get('exchange_segment')
                if sid and seg:
                    insts.append({'exchangeSegment': segment_to_id(seg), 'exchangeInstrumentID': int(sid)})
            except: continue
    
    # Always include major indices
    indices_to_track = [
        {'exchangeSegment': 1, 'exchangeInstrumentID': 26000},  # NIFTY 50
        {'exchangeSegment': 11, 'exchangeInstrumentID': 26065}, # SENSEX
        {'exchangeSegment': 1, 'exchangeInstrumentID': 26001},  # BANKNIFTY
        {'exchangeSegment': 1, 'exchangeInstrumentID': 26002}   # INDIA VIX
    ]
    for idx in indices_to_track:
        if not any(i['exchangeInstrumentID'] == idx['exchangeInstrumentID'] for i in insts):
            insts.append(idx)
    
    # 1501 for everything (Touchline)
    if insts:
        res1 = xts.market_data_xts.send_subscription(Instruments=insts, xtsMessageCode=1501)
        print(f"[XTS] Subscription 1501 Result: {res1}", flush=True)
    
    # 1505 specifically for Indices (IndexData)
    indices = [i for i in insts if i['exchangeInstrumentID'] in [26000, 26065, 26001, 26002]]
    if indices:
        print(f"[XTS Socket] Sending Index-specific subscription (1505) for {len(indices)} instruments...", flush=True)
        res2 = xts.market_data_xts.send_subscription(Instruments=indices, xtsMessageCode=1505)
        print(f"[XTS] Subscription 1505 Result: {res2}", flush=True)

def subscribe(xts, instruments, mode=1501):
    """
    Centralized subscription logic with chunking.
    """
    try:
        # Add to fallback poll set
        for inst in instruments:
            active_poll_instruments.add((inst['exchangeSegment'], inst['exchangeInstrumentID']))
        
        # Send subscription in chunks of 100 (API limit)
        results = []
        chunk_size = 100
        print(f"[Prices] Subscribing to {len(instruments)} instruments via Mode {mode} in chunks of {chunk_size}...", flush=True)
        
        for i in range(0, len(instruments), chunk_size):
            chunk = instruments[i:i + chunk_size]
            res = xts.market_data_xts.send_subscription(Instruments=chunk, xtsMessageCode=mode)
            results.append(res)
            
        return results[0] if results else {"type": "success"}
    except Exception as e:
        print(f"[Prices] Subscription Error: {e}", flush=True)
        return {"type": "error", "message": str(e)}
