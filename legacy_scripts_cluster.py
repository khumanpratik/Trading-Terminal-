# LEGACY SCRIPTS CLUSTER
# This file contains the consolidated code from original test, diagnostic, check, and brute scripts.
# To run a specific script, use: python legacy_scripts_cluster.py <script_name_without_ext>
# Example: python legacy_scripts_cluster.py test_2016_data

import os, json, time, requests, sys, threading, asyncio
from datetime import datetime, timedelta
from dotenv import load_dotenv

# Common setup
load_dotenv()

# Function registry
SCRIPTS = {}

def register(name):
    def decorator(func):
        SCRIPTS[name] = func
        return func
    return decorator


################################################################################
# SOURCE: test_2016_data.py
################################################################################
@register("test_2016_data")
def test_2016_data():
    print(f'\n>>> Running clustered script: test_2016_data.py')
    import os
    import json
    from datetime import datetime
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    
    load_dotenv()
    
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), os.getenv("XTS_SOURCE", "WEB"), os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    start = "Feb 25 2016 09:15:00"
    end = "Feb 25 2016 15:30:00"
    
    print(f"Fetching Friday data: {start} to {end}")
    res = xts.get_ohlc(1, 2885, start, end, 1)
    data = res.get('result', {}).get('dataReponse', '')
    print(f"Status: {res.get('description')} | Data Length: {len(data)}")
    if data:
        print(f"Sample: {data[:200]}")


################################################################################
# SOURCE: test_all_jainam_paths.py
################################################################################
@register("test_all_jainam_paths")
def test_all_jainam_paths():
    print(f'\n>>> Running clustered script: test_all_jainam_paths.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    
    # Test standard and binary paths for symphony fintech
    urls_to_test = [
        "https://jtrade.jainam.in:5000/apimarketdata/auth/login",
        "https://jtrade.jainam.in:5000/apibinarymarketdata/auth/login",
        "https://jtrade.jainam.in:5000/marketdata/auth/login",
        "https://jtrade.jainam.in:5000/CTCLmarketdata/auth/login"
    ]
    
    print("Testing all Jainam Sandox Market Data endpoints:")
    for url in urls_to_test:
        print(f"\n--- {url} ---")
        try:
            res = requests.post(url, json={
                "appKey": apiKey,
                "secretKey": secretKey,
                "source": "WEB"
            }, verify=False)
            
            try:
                rjs = res.json()
                if rjs.get('type') == 'success':
                    print(f"SUCCESS! (Token generated)")
                else:
                    print(f"FAILED: {rjs.get('description')}")
            except:
                if "404" in res.text:
                    print("FAILED: Endpoint 404 (Does not exist)")
                else:
                    print(f"FAILED: Status {res.status_code}")
        except Exception as e:
            print(f"Error: {e}")


################################################################################
# SOURCE: test_ctcl.py
################################################################################
@register("test_ctcl")
def test_ctcl():
    print(f'\n>>> Running clustered script: test_ctcl.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    
    root = "https://jtrade.jainam.in:5000/marketdata"
    
    print("Testing with source='CTCL':")
    
    try:
        res = requests.post(f"{root}/auth/login", json={
            "appKey": apiKey,
            "secretKey": secretKey,
            "source": "CTCL"
        }, verify=False)
        
        print("Status:", res.status_code)
        print("Response:", res.text)
    except Exception as e:
        print(f"Error: {e}")


################################################################################
# SOURCE: test_lib_ohlc.py
################################################################################
@register("test_lib_ohlc")
def test_lib_ohlc():
    print(f'\n>>> Running clustered script: test_lib_ohlc.py')
    import os
    import requests
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    load_dotenv()
    
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    
    xts = XTSConnect(apiKey, secretKey, 'WEB', root)
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): 
                xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    # Use the exact format from XTS samples
    start = '24/02/2016 09:15:00'
    end = '24/02/2016 15:30:00'
    
    print(f"Requesting OHLC for 26000 from {start} to {end}...")
    res = xts.get_ohlc(1, 26000, start, end, 1)
    print(f"Library Result: {res}")


################################################################################
# SOURCE: test_live_interactive.py
################################################################################
@register("test_live_interactive")
def test_live_interactive():
    print(f'\n>>> Running clustered script: test_live_interactive.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_INTERACTIVE_API_KEY")
    secretKey = os.getenv("XTS_INTERACTIVE_API_SECRET")
    root = "https://jtrade.jainam.in/interactive"
    
    print(f"Testing Interactive LIVE Login with URL: {root}...")
    try:
        res = requests.post(f"{root}/user/session", json={
            "appKey": apiKey,
            "secretKey": secretKey,
            "source": "WEB"
        }, verify=True)
        print("Status code:", res.status_code)
        print("Response:", res.text)
    except Exception as e:
        print(f"Error: {e}")


################################################################################
# SOURCE: test_live_login.py
################################################################################
@register("test_live_login")
def test_live_login():
    print(f'\n>>> Running clustered script: test_live_login.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    # Production URL (no port 5000)
    root = "https://jtrade.jainam.in/apimarketdata"
    
    print(f"Testing Market Data LIVE Login with URL: {root}...")
    try:
        res = requests.post(f"{root}/auth/login", json={
            "appKey": apiKey,
            "secretKey": secretKey,
            "source": "WEB"
        }, verify=True)
        print("Status code:", res.status_code)
        print("Response:", res.text)
    except Exception as e:
        print(f"Error: {e}")


################################################################################
# SOURCE: test_marketdata_path.py
################################################################################
@register("test_marketdata_path")
def test_marketdata_path():
    print(f'\n>>> Running clustered script: test_marketdata_path.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    
    # The user asked to test this exact URL
    root = "https://jtrade.jainam.in:5000/marketdata"
    
    print(f"Testing Auth with URL: {root}")
    
    try:
        res = requests.post(f"{root}/auth/login", json={
            "appKey": apiKey,
            "secretKey": secretKey,
            "source": "WEB"
        }, verify=False)
        
        print("Login Status code:", res.status_code)
        try:
            rjs = res.json()
            print(f"Login Response: {rjs.get('type')} - {rjs.get('description')}")
            if rjs.get('type') == 'success':
                token = rjs['result']['token']
                print("Token acquired. Testing OHLC...")
                
                # Test OHLC using this endpoint
                params = {
                    "exchangeSegment": 1,
                    "exchangeInstrumentID": 2885,
                    "startTime": "Mar 09 2016 09:15:00",
                    "endTime": "Mar 09 2016 15:30:00",
                    "compressionValue": 1
                }
                r = requests.get(f"{root}/instruments/ohlc", params=params, headers={"Authorization": token}, verify=False)
                print("OHLC Status code:", r.status_code)
                
                # Check length of response instead of printing whole thing
                data = r.json().get('result', {}).get('dataReponse', '')
                print(f"OHLC Data length: {len(data)}")
                if data:
                    print("OHLC DATA FOUND!!!")
        except Exception as e:
            print(f"Failed to parse or fetch: {res.text[:100]} Error: {e}")
            
    except Exception as e:
        print(f"Request Error: {e}")


################################################################################
# SOURCE: test_nfo_ohlc.py
################################################################################
@register("test_nfo_ohlc")
def test_nfo_ohlc():
    print(f'\n>>> Running clustered script: test_nfo_ohlc.py')
    import os
    import json
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    
    load_dotenv()
    
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), os.getenv("XTS_SOURCE", "WEB"), os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    # Search for BANKNIFTY Futures
    master = xts.get_master(["NSEFO"]) # NSEFO
    print("Master data length:", len(master))
    print("Master Keys:", master.keys())
    if 'result' in master:
        print("Result Type:", type(master['result']))
        m_str = master['result']
        lines = m_str.split('\n')
    else:
        print("Raw Response:", master)
        lines = []
        if 'BANKNIFTY' in line and 'FUT' in line:
            print(f"Candidate: {line}")
            # Format: Segment|ID|Symbol...
            parts = line.split('|')
            if len(parts) > 1:
                iid = parts[1]
                print(f"Testing OHLC for BANKNIFTY FUT ID: {iid}")
                # Try 2016 and 2026
                for yr in [2016, 2026]:
                    start = f"Feb 25 {yr} 09:15:00"
                    end = f"Feb 25 {yr} 15:30:00"
                    res = xts.get_ohlc(2, iid, start, end, 1)
                    data = res.get('result', {}).get('dataReponse', '')
                    print(f"Year: {yr} | Status: {res.get('description')} | Data: {len(data)}")
                    if data:
                        print(f"SUCCESS! {data[:200]}")
                        break
            break


################################################################################
# SOURCE: test_nfo_ohlc_v2.py
################################################################################
@register("test_nfo_ohlc_v2")
def test_nfo_ohlc_v2():
    print(f'\n>>> Running clustered script: test_nfo_ohlc_v2.py')
    import os
    import json
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    
    load_dotenv()
    
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), os.getenv("XTS_SOURCE", "WEB"), os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    # Search for BANKNIFTY Futures
    master = xts.get_master(["NSEFO"])
    if 'result' in master:
        m_str = master['result']
        for line in m_str.split('\n'):
            if 'BANKNIFTY' in line and 'FUT' in line:
                parts = line.split('|')
                if len(parts) > 1:
                    iid = parts[1]
                    print(f"Testing OHLC for BANKNIFTY FUT ID: {iid}")
                    # Replay dates for today
                    start = "Mar 09 2016 09:15:00"
                    end = "Mar 09 2016 15:30:00"
                    res = xts.get_ohlc(2, iid, start, end, 1)
                    data = res.get('result', {}).get('dataReponse', '')
                    print(f"Status: {res.get('description')} | Data Size: {len(data)}")
                    if data:
                        print(f"SUCCESS! Sample: {data[:200]}")
                break
    else:
        print("Master fetch failed.")


################################################################################
# SOURCE: test_ohlc_format.py
################################################################################
@register("test_ohlc_format")
def test_ohlc_format():
    print(f'\n>>> Running clustered script: test_ohlc_format.py')
    import os
    import time
    from datetime import datetime, timedelta
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = os.getenv("XTS_SOURCE", "WEB")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    xts = XTSConnect(apiKey, secretKey, source, root)
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    res = xts.marketdata_login()
    token = res['result']['token']
    
    # Last 1 day
    from datetime import datetime, timedelta
    end = datetime.now()
    start = end - timedelta(days=2) # Go back 2 days to ensure we hit a trading day
    
    # Typical formats to try:
    formats = [
        ('%b %d %Y %H:%M:%S', 'MMM DD YYYY'),
        ('%d-%m-%Y %H:%M:%S', 'DD-MM-YYYY'),
        ('%Y-%m-%d %H:%M:%S', 'YYYY-MM-DD')
    ]
    
    for fmt, name in formats:
        start_str = start.strftime(fmt)
        end_str = end.strftime(fmt)
        print(f"\n--- Testing format {name}: {start_str} ---")
        ohlc_res = xts.get_ohlc(
            exchangeSegment=1,
            exchangeInstrumentID=2885,
            startTime=start_str,
            endTime=end_str,
            compressionValue=1
        )
        data = ohlc_res.get('result', {}).get('dataReponse', '')
        print(f"Response: {ohlc_res.get('description')} | Data Length: {len(data)}")
        if data:
            print(f"Sample data: {data[:100]}")
            break


################################################################################
# SOURCE: test_ohlc_formats_bin.py
################################################################################
@register("test_ohlc_formats_bin")
def test_ohlc_formats_bin():
    print(f'\n>>> Running clustered script: test_ohlc_formats_bin.py')
    import os
    import requests
    from dotenv import load_dotenv
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    # Try Binary Path
    login_url = f"{root}/apibinarymarketdata/auth/login"
    res = requests.post(login_url, json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"})
    print(f"Login Response: {res.status_code}")
    try:
        data = res.json()
        token = data['result']['token']
        print(f"Token acquired: {token[:10]}...")
    except:
        print(f"Login failed: {res.text}")
        exit()
    
    # Test different formats
    formats = [
        '24-02-2026 09:15:00',
        'Feb 24 2026 09:15:00',
        '2026-02-24 09:15:00'
    ]
    
    for fmt in formats:
        params = {
            'exchangeSegment': 1,
            'exchangeInstrumentID': 2885,
            'startTime': '24/02/2026 09:15:00',
            'endTime': '24/02/2026 15:30:00',
            'compressionValue': 1
        }
        headers = {'Authorization': token}
        url_bin = f"{root}/apibinarymarketdata/instruments/ohlc"
        r_bin = requests.get(url_bin, params=params, headers=headers)
        print(f"\nFormat: {fmt} | Status: {r_bin.status_code}")
        print(r_bin.json())


################################################################################
# SOURCE: test_ohlc_json_only.py
################################################################################
@register("test_ohlc_json_only")
def test_ohlc_json_only():
    print(f'\n>>> Running clustered script: test_ohlc_json_only.py')
    import os
    import requests
    from dotenv import load_dotenv
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    # Try JSON Path only
    login_url = f"{root}/apimarketdata/auth/login"
    res = requests.post(login_url, json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"})
    print(f"Login Response: {res.status_code}")
    try:
        data = res.json()
        token = data['result']['token']
        print(f"Token acquired: {token[:10]}...")
    except:
        print(f"Login failed: {res.text}")
        exit()
    
    params = {
        'exchangeSegment': 1,
        'exchangeInstrumentID': 2885,
        'startTime': '24-02-2026 09:15:00',
        'endTime': '24-02-2026 15:30:00',
        'compressionValue': 1
    }
    headers = {'Authorization': token}
    
    url_json = f"{root}/apimarketdata/instruments/ohlc"
    r_json = requests.get(url_json, params=params, headers=headers)
    print(f"\nJSON OHLC Path: {r_json.status_code}")
    try:
        print(r_json.json())
    except:
        print(f"Error Content: {r_json.text[:200]}")


################################################################################
# SOURCE: test_ohlc_paths.py
################################################################################
@register("test_ohlc_paths")
def test_ohlc_paths():
    print(f'\n>>> Running clustered script: test_ohlc_paths.py')
    import os
    import requests
    from dotenv import load_dotenv
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    # 1. Login to get token
    login_url = f"{root}/apibinarymarketdata/auth/login"
    res = requests.post(login_url, json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"})
    token = res.json()['result']['token']
    print(f"Token: {token[:10]}...")
    
    params = {
        'exchangeSegment': 1,
        'exchangeInstrumentID': 2885,
        'startTime': 'Feb 24 2026 09:15:00',
        'endTime': 'Feb 24 2026 15:30:00',
        'compressionValue': 60
    }
    headers = {'Authorization': token}
    
    # 2. Try Binary Path
    url_bin = f"{root}/apibinarymarketdata/instruments/ohlc"
    r_bin = requests.get(url_bin, params=params, headers=headers)
    print(f"\nBinary Path: {r_bin.status_code}")
    print(r_bin.json())
    
    # 3. Try JSON Path
    url_json = f"{root}/apimarketdata/instruments/ohlc"
    r_json = requests.get(url_json, params=params, headers=headers)
    print(f"\nJSON Path: {r_json.status_code}")
    print(r_json.json())


################################################################################
# SOURCE: test_poll_reliance.py
################################################################################
@register("test_poll_reliance")
def test_poll_reliance():
    print(f'\n>>> Running clustered script: test_poll_reliance.py')
    import os
    import json
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = os.getenv("XTS_SOURCE", "WEB")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    xts = XTSConnect(apiKey, secretKey, source, root)
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    instruments = [{'exchangeSegment': 1, 'exchangeInstrumentID': 2885}] # Reliance
    res = xts.get_quote(instruments, xtsMessageCode=1501, publishFormat='JSON')
    print(f"Reliance Quote: {res}")


################################################################################
# SOURCE: test_prod_keys.py
################################################################################
@register("test_prod_keys")
def test_prod_keys():
    print(f'\n>>> Running clustered script: test_prod_keys.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = "https://jtrade.jainam.in/apimarketdata"
    
    print(f"Testing Auth with: AppKey={apiKey}, SecretKey={secretKey}")
    
    try:
        res = requests.post(f"{root}/auth/login", json={
            "appKey": apiKey,
            "secretKey": secretKey,
            "source": "WEB"
        }, verify=True)
        
        print("Status code:", res.status_code)
        print("Response payload:", res.text)
        
    except Exception as e:
        print(f"Error: {e}")


################################################################################
# SOURCE: test_socketio_sleep.py
################################################################################
@register("test_socketio_sleep")
def test_socketio_sleep():
    print(f'\n>>> Running clustered script: test_socketio_sleep.py')
    from flask import Flask
    from flask_socketio import SocketIO
    app = Flask(__name__)
    socketio = SocketIO(app, async_mode='threading')
    print(f"socketio.sleep exists? {hasattr(socketio, 'sleep')}")
    if hasattr(socketio, 'sleep'):
        print("Calling socketio.sleep(0.1)...")
        socketio.sleep(0.1)
        print("Done.")


################################################################################
# SOURCE: test_supabase.py
################################################################################
@register("test_supabase")
def test_supabase():
    print(f'\n>>> Running clustered script: test_supabase.py')
    import os
    from dotenv import load_dotenv
    from supabase import create_client
    
    load_dotenv()
    url = os.getenv("SUPABASE_URL")
    key = os.getenv("SUPABASE_KEY")
    
    print(f"URL: {url}")
    try:
        supabase = create_client(url, key)
        res = supabase.table("instruments").select("count", count="exact").limit(1).execute()
        print(f"Success! Count: {res.count}")
    except Exception as e:
        print(f"Failed: {e}")


################################################################################
# SOURCE: test_symphony_interactive.py
################################################################################
@register("test_symphony_interactive")
def test_symphony_interactive():
    print(f'\n>>> Running clustered script: test_symphony_interactive.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_INTERACTIVE_API_KEY")
    secretKey = os.getenv("XTS_INTERACTIVE_API_SECRET")
    
    urls_to_test = [
        "https://developers.symphonyfintech.in/interactive/user/session",
    ]
    
    for url in urls_to_test:
        print(f"\nTesting Interactive Login on: {url}")
        try:
            res = requests.post(url, json={
                "appKey": apiKey,
                "secretKey": secretKey,
                "source": "WEB"
            }, verify=True)
            
            print(f"Status code: {res.status_code}")
            try:
                rjs = res.json()
                print(f"Response: {rjs.get('type')} - {rjs.get('description')}")
            except:
                print(f"Raw Response: {res.text[:100]}")
        except Exception as e:
            print(f"Error: {e}")


################################################################################
# SOURCE: test_symphony_keys.py
################################################################################
@register("test_symphony_keys")
def test_symphony_keys():
    print(f'\n>>> Running clustered script: test_symphony_keys.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    
    # Test standard and binary paths for symphony fintech
    urls_to_test = [
        "https://developers.symphonyfintech.in/apimarketdata/auth/login",
        "https://developers.symphonyfintech.in/apibinarymarketdata/auth/login",
        "https://developers.symphonyfintech.in/marketdata/auth/login"
    ]
    
    for url in urls_to_test:
        print(f"\nTesting Market Data Login on: {url}")
        try:
            res = requests.post(url, json={
                "appKey": apiKey,
                "secretKey": secretKey,
                "source": "WEB"
            }, verify=True)
            
            print(f"Status code: {res.status_code}")
            try:
                rjs = res.json()
                print(f"Response: {rjs.get('type')} - {rjs.get('description')}")
                if rjs.get('type') == 'success':
                    print(f"  Token acquired successfully!")
            except:
                print(f"Raw Response: {res.text[:100]}")
        except Exception as e:
            print(f"Error: {e}")


################################################################################
# SOURCE: test_user_ohlc.py
################################################################################
@register("test_user_ohlc")
def test_user_ohlc():
    print(f'\n>>> Running clustered script: test_user_ohlc.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    
    # The exact URL you provided
    root = "https://jtrade.jainam.in:5000/apibinarymarketdata"
    
    print(f"Logging in to: {root}/auth/login")
    
    try:
        # 1. Login to get token
        login_res = requests.post(f"{root}/auth/login", json={
            "appKey": apiKey,
            "secretKey": secretKey,
            "source": "WEB"
        }, verify=False)
        
        login_data = login_res.json()
        if login_data.get('type') == 'success':
            token = login_data['result']['token']
            print("SUCCESS! Token Acquired.\n")
            
            # 2. Try to fetch OHLC History for RELIANCE (Instrument ID: 2885)
            url = f"{root}/instruments/ohlc"
            params = {
                "exchangeSegment": 1,
                "exchangeInstrumentID": 2885, # Reliance
                "startTime": "Mar 08 2016 09:15:00",
                "endTime": "Mar 09 2016 15:30:00",
                "compressionValue": 1 # 1 Minute Candles
            }
            
            print(f"Requesting History from: {url}")
            print(f"Params: {params}")
            
            r = requests.get(url, params=params, headers={"Authorization": token}, verify=False)
            ohlc_data = r.json()
            
            print("\n--- OHLC API RESPONSE ---")
            print(f"Status Code: {r.status_code}")
            print(f"Response Type: {ohlc_data.get('type')}")
            print(f"Description: {ohlc_data.get('description')}")
            
            history = ohlc_data.get('result', {}).get('dataReponse', '')
            print("\n--- HISTORICAL CHART DATA (Actual Candles) ---")
            if history == "":
                print("RESULT: \"\" (The simulator database returned an empty string. No candles exist)")
            else:
                print(f"RESULT: {history}")
                
        else:
            print(f"Login Failed: {login_data}")
    
    except Exception as e:
        print(f"Error: {e}")


################################################################################
# SOURCE: test_xts_endpoints.py
################################################################################
@register("test_xts_endpoints")
def test_xts_endpoints():
    print(f'\n>>> Running clustered script: test_xts_endpoints.py')
    import os
    import requests
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = os.getenv("XTS_SOURCE", "WEB")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    print(f"Testing root: {root}")
    
    # 1. Login to get token
    xts = XTSConnect(apiKey, secretKey, source, root)
    
    # Try login on standard path
    try:
        res = xts.marketdata_login()
        print(f"Login (standard): {res.get('type')}")
    except Exception as e:
        print(f"Login (standard) failed: {e}")
    
    # Try login on binary path
    xts_bin = XTSConnect(apiKey, secretKey, source, root)
    if hasattr(xts_bin, '_routes'):
        for k, v in xts_bin._routes.items():
            if '/apimarketdata' in str(v): xts_bin._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    try:
        res_bin = xts_bin.marketdata_login()
        print(f"Login (binary): {res_bin.get('type')}")
        token = res_bin['result']['token']
    except Exception as e:
        print(f"Login (binary) failed: {e}")
        token = None
    
    if token:
        # 2. Test Get Quote on both
        instruments = [{'exchangeSegment': 1, 'exchangeInstrumentID': 26000}]
        
        # Try Get Quote on BINARY
        try:
            q_bin = xts_bin.get_quote(instruments, xtsMessageCode=1501, publishFormat='JSON')
            print(f"Get Quote (binary): {q_bin.get('type')}")
        except Exception as e:
            print(f"Get Quote (binary) failed: {e}")
    
        # Try Get Quote on STANDARD (using binary token)
        xts_std = XTSConnect(apiKey, secretKey, source, root)
        xts_std.market_data_token = token # Manually set
        try:
            q_std = xts_std.get_quote(instruments, xtsMessageCode=1501, publishFormat='JSON')
            print(f"Get Quote (standard): {q_std.get('type')}")
        except Exception as e:
            print(f"Get Quote (standard) failed: {e}")


################################################################################
# SOURCE: test_xts_oi_live.py
################################################################################
@register("test_xts_oi_live")
def test_xts_oi_live():
    print(f'\n>>> Running clustered script: test_xts_oi_live.py')
    from db_manager import SupabaseManager
    db = SupabaseManager() # Initialize early to avoid yfinance conflict
    
    from premarket import premarket
    from server import XTSManager
    import json
    import time
    
    def test_xts_oi():
        # Use the globally initialized db
        global db
        
        print("\n[DB] Testing get_expiries('NIFTY') BEFORE XTS Login...")
        expiries = db.get_expiries('NIFTY')
        if not expiries:
            print("[DB] No expiries found in DB for NIFTY")
        else:
            print(f"[DB] Found {len(expiries)} expiries. Nearest: {expiries[0]}")
    
        xts = XTSManager()
        print("Logging into XTS...")
        xts.login_interactive()
        res = xts.login_market_data()
        if res.get('type') != 'success':
            print(f"Market Data Login Failed: {res}")
            return
    
        premarket.set_dependencies(xts, db)
        
        print("\nTesting _fetch_from_xts for NIFTY (Nearest Expiry)...")
        expiries = db.get_expiries('NIFTY')
        if not expiries:
            print("No expiries found in DB for NIFTY")
            return
            
        target = expiries[0]
        print(f"Target Expiry: {target}")
        
        res = premarket._fetch_from_xts('NIFTY', target_expiry=target)
        print(f"NIFTY Result: {json.dumps(res, indent=2)}")
    
        print("\nTesting _fetch_from_xts for SENSEX (Nearest Expiry)...")
        expiries_s = db.get_expiries('SENSEX')
        if expiries_s:
            target_s = expiries_s[0]
            print(f"Target Expiry SENSEX: {target_s}")
            res_s = premarket._fetch_from_xts('SENSEX', target_expiry=target_s)
            print(f"SENSEX Result: {json.dumps(res_s, indent=2)}")
        else:
            print("No expiries found for SENSEX")
    
    if __name__ == "__main__":
        test_xts_oi()


################################################################################
# SOURCE: test_xts_socket.py
################################################################################
@register("test_xts_socket")
def test_xts_socket():
    print(f'\n>>> Running clustered script: test_xts_socket.py')
    import os
    import time
    import threading
    import asyncio
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    from xts_api_client.market_data_socket import MDSocket_io
    
    load_dotenv()
    
    class MDClient:
        def on_connect(self):
            print("Connected!")
        def on_message(self, data):
            print(f"Message: {data[:200]}...")
        def on_error(self, data):
            print(f"Error: {data}")
        def __getattr__(self, name):
            if name.startswith('on_'):
                return self.on_message
            raise AttributeError(f"'{type(self).__name__}' object has no attribute '{name}'")
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = os.getenv("XTS_SOURCE", "WEB")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    xts = XTSConnect(apiKey, secretKey, source, root)
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    res = xts.marketdata_login()
    print(f"Login: {res}")
    token = res['result']['token']
    user_id = res['result']['userID']
    
    soc = MDSocket_io(token, user_id, root, MDClient())
    soc.publishFormat = 'JSON'
    
    def run():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        path = '/apibinarymarketdata/socket.io'
        loop.run_until_complete(soc.connect(socketio_path=path))
        
        print("Subscribing to 26000 (NIFTY)...")
        instruments = [{'exchangeSegment': 1, 'exchangeInstrumentID': 26000}]
        res_sub = xts.send_subscription(Instruments=instruments, xtsMessageCode=1501)
        print(f"Subscription Result: {res_sub}")
        
        loop.run_until_complete(soc.wait())
    
    threading.Thread(target=run, daemon=True).start()
    
    time.sleep(30)
    print("Test done.")


################################################################################
# SOURCE: test_xts_socket_1502.py
################################################################################
@register("test_xts_socket_1502")
def test_xts_socket_1502():
    print(f'\n>>> Running clustered script: test_xts_socket_1502.py')
    import os
    import time
    import threading
    import asyncio
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    from xts_api_client.market_data_socket import MDSocket_io
    
    load_dotenv()
    
    class MDClient:
        def on_connect(self):
            print("Connected!")
        def on_message(self, data):
            print(f"Message: {data[:200]}...")
        def on_error(self, data):
            print(f"Error: {data}")
        def __getattr__(self, name):
            if name.startswith('on_'):
                return self.on_message
            raise AttributeError(f"'{type(self).__name__}' object has no attribute '{name}'")
    
    # Use Market Data API Credentials
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = os.getenv("XTS_SOURCE", "WEB")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    xts = XTSConnect(apiKey, secretKey, source, root)
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    res = xts.marketdata_login()
    token = res['result']['token']
    user_id = res['result']['userID']
    
    soc = MDSocket_io(token, user_id, root, MDClient())
    soc.publishFormat = 'JSON'
    
    def run():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        path = '/apibinarymarketdata/socket.io'
        loop.run_until_complete(soc.connect(socketio_path=path))
        
        # Try 1502 (Market Data) for Reliance (2885)
        print("Subscribing to 2885 (RELIANCE) with 1502...")
        instruments = [{'exchangeSegment': 1, 'exchangeInstrumentID': 2885}]
        xts.send_subscription(Instruments=instruments, xtsMessageCode=1502)
        
        loop.run_until_complete(soc.wait())
    
    threading.Thread(target=run, daemon=True).start()
    
    time.sleep(30)
    print("Test done.")


################################################################################
# SOURCE: test_xts_socket_1505.py
################################################################################
@register("test_xts_socket_1505")
def test_xts_socket_1505():
    print(f'\n>>> Running clustered script: test_xts_socket_1505.py')
    import os
    import time
    import threading
    import asyncio
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    from xts_api_client.market_data_socket import MDSocket_io
    
    load_dotenv()
    
    class MDClient:
        def on_connect(self):
            print("Connected!")
        def on_message(self, data):
            print(f"Message: {data[:200]}...")
        def on_error(self, data):
            print(f"Error: {data}")
        def __getattr__(self, name):
            if name.startswith('on_'):
                return self.on_message
            raise AttributeError(f"'{type(self).__name__}' object has no attribute '{name}'")
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = os.getenv("XTS_SOURCE", "WEB")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    xts = XTSConnect(apiKey, secretKey, source, root)
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    res = xts.marketdata_login()
    token = res['result']['token']
    user_id = res['result']['userID']
    
    soc = MDSocket_io(token, user_id, root, MDClient())
    soc.publishFormat = 'JSON'
    
    def run():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        path = '/apibinarymarketdata/socket.io'
        loop.run_until_complete(soc.connect(socketio_path=path))
        
        print("Subscribing to 26000 (NIFTY) with 1505...")
        instruments = [{'exchangeSegment': 1, 'exchangeInstrumentID': 26000}]
        xts.send_subscription(Instruments=instruments, xtsMessageCode=1505)
        
        loop.run_until_complete(soc.wait())
    
    threading.Thread(target=run, daemon=True).start()
    
    time.sleep(30)
    print("Test done.")


################################################################################
# SOURCE: test_xts_socket_nifty_1501.py
################################################################################
@register("test_xts_socket_nifty_1501")
def test_xts_socket_nifty_1501():
    print(f'\n>>> Running clustered script: test_xts_socket_nifty_1501.py')
    import os
    import time
    import threading
    import asyncio
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    from xts_api_client.market_data_socket import MDSocket_io
    
    load_dotenv()
    
    class MDClient:
        def on_connect(self):
            print("Connected!")
        def on_message(self, data):
            print(f"Message: {data[:200]}...")
        def on_error(self, data):
            print(f"Error: {data}")
        def __getattr__(self, name):
            if name.startswith('on_'):
                return self.on_message
            raise AttributeError(f"'{type(self).__name__}' object has no attribute '{name}'")
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = os.getenv("XTS_SOURCE", "WEB")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    xts = XTSConnect(apiKey, secretKey, source, root)
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    res = xts.marketdata_login()
    token = res['result']['token']
    user_id = res['result']['userID']
    
    soc = MDSocket_io(token, user_id, root, MDClient())
    soc.publishFormat = 'JSON'
    
    def run():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        path = '/apibinarymarketdata/socket.io'
        loop.run_until_complete(soc.connect(socketio_path=path))
        
        # Try 1501 for Nifty (26000)
        print("Subscribing to 26000 (NIFTY) with 1501 (Touchline)...")
        instruments = [{'exchangeSegment': 1, 'exchangeInstrumentID': 26000}]
        xts.send_subscription(Instruments=instruments, xtsMessageCode=1501)
        
        loop.run_until_complete(soc.wait())
    
    threading.Thread(target=run, daemon=True).start()
    
    time.sleep(30)
    print("Test done.")


################################################################################
# SOURCE: test_xts_socket_reliance.py
################################################################################
@register("test_xts_socket_reliance")
def test_xts_socket_reliance():
    print(f'\n>>> Running clustered script: test_xts_socket_reliance.py')
    import os
    import time
    import threading
    import asyncio
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    from xts_api_client.market_data_socket import MDSocket_io
    
    load_dotenv()
    
    class MDClient:
        def on_connect(self):
            print("Connected!")
        def on_message(self, data):
            print(f"Message: {data[:200]}...")
        def on_error(self, data):
            print(f"Error: {data}")
        def __getattr__(self, name):
            if name.startswith('on_'):
                return self.on_message
            raise AttributeError(f"'{type(self).__name__}' object has no attribute '{name}'")
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = os.getenv("XTS_SOURCE", "WEB")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    xts = XTSConnect(apiKey, secretKey, source, root)
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    res = xts.marketdata_login()
    token = res['result']['token']
    user_id = res['result']['userID']
    
    soc = MDSocket_io(token, user_id, root, MDClient())
    soc.publishFormat = 'JSON'
    
    def run():
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        path = '/apibinarymarketdata/socket.io'
        loop.run_until_complete(soc.connect(socketio_path=path))
        
        print("Subscribing to 2885 (RELIANCE)...")
        instruments = [{'exchangeSegment': 1, 'exchangeInstrumentID': 2885}]
        xts.send_subscription(Instruments=instruments, xtsMessageCode=1501)
        
        loop.run_until_complete(soc.wait())
    
    threading.Thread(target=run, daemon=True).start()
    
    time.sleep(30)
    print("Test done.")


################################################################################
# SOURCE: diag_ohlc.py
################################################################################
@register("diag_ohlc")
def diag_ohlc():
    print(f'\n>>> Running clustered script: diag_ohlc.py')
    import os
    import json
    import time
    from datetime import datetime, timedelta
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = os.getenv("XTS_SOURCE", "WEB")
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    xts = XTSConnect(apiKey, secretKey, source, root)
    
    # Fix routes to binary
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    # 1. Get Live Quote for Nifty 50 to see current server time/date
    instruments = [{'exchangeSegment': 1, 'exchangeInstrumentID': 26000}]
    quote = xts.get_quote(instruments, xtsMessageCode=1501, publishFormat='JSON')
    print("--- NIFTY QUOTE RAW ---")
    print(quote['result']['listQuotes'][0])
    
    # 2. Extract timestamp from quote
    try:
        q_data = json.loads(quote['result']['listQuotes'][0])
        ltt = q_data.get('LastTradedTime')
        if ltt:
            dt = datetime.fromtimestamp(ltt)
            print(f"\nServer Time (from LTT): {dt}")
            
            # Try OHLC for the last 2 hours based on this time
            end_dt = dt
            start_dt = dt - timedelta(hours=2)
            
            # Standard Format: 'Oct 16 2023 09:00:00'
            fmt = '%b %d %Y %H:%M:%S'
            start_str = start_dt.strftime(fmt)
            end_str = end_dt.strftime(fmt)
            
            print(f"\nFetching OHLC for Nifty (26000) from {start_str} to {end_str}...")
            ohlc = xts.get_ohlc(1, 26000, start_str, end_str, 1)
            print("--- OHLC RESPONSE ---")
            print(json.dumps(ohlc, indent=2))
    except Exception as e:
        print(f"Error checking quote time: {e}")
    
    # 3. Check Index List
    indices = xts.get_index_list(1)
    print("\n--- INDEX LIST (NSECM) ---")
    print(json.dumps(indices, indent=2))


################################################################################
# SOURCE: diag_ohlc_cross.py
################################################################################
@register("diag_ohlc_cross")
def diag_ohlc_cross():
    print(f'\n>>> Running clustered script: diag_ohlc_cross.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root_bin = "https://jtrade.jainam.in:5000/apibinarymarketdata"
    root_std = "https://jtrade.jainam.in:5000/apimarketdata"
    
    print(f"Logging in to {root_bin}...")
    res = requests.post(f"{root_bin}/auth/login", json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"}, verify=False)
    token = res.json()['result']['token']
    print("Token acquired.")
    
    # Test OHLC on STANDARD path using BINARY token
    # Many XTS instances allow this, and some ONLY have OHLC on the standard path.
    url = f"{root_std}/instruments/ohlc"
    params = {
        "exchangeSegment": 1,
        "exchangeInstrumentID": 2885,
        "startTime": "Mar 01 2016 09:15:00",
        "endTime": "Mar 09 2016 15:30:00",
        "compressionValue": 1
    }
    headers = {"Authorization": token}
    
    print(f"Requesting OHLC on STANDARD PATH: {url}")
    r = requests.get(url, params=params, headers=headers, verify=False)
    print("Status:", r.status_code)
    print("Body:", r.text)


################################################################################
# SOURCE: diag_ohlc_multiyear.py
################################################################################
@register("diag_ohlc_multiyear")
def diag_ohlc_multiyear():
    print(f'\n>>> Running clustered script: diag_ohlc_multiyear.py')
    import os
    from datetime import datetime
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), "WEB", os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    ranges = [
        ("Dec 01 2023 09:15:00", "Dec 05 2023 15:30:00", "Dec 2023"),
        ("Mar 01 2024 09:15:00", "Mar 05 2024 15:30:00", "Mar 2024"),
        ("Feb 01 2016 09:15:00", "Feb 28 2016 15:30:00", "Feb 2016")
    ]
    
    for s, e, lbl in ranges:
        print(f"Testing {lbl}: {s} to {e}")
        res = xts.get_ohlc(1, 2885, s, e, 1) # Reliance
        data = res.get('result', {}).get('dataReponse', '')
        print(f"  Result: {len(data)}")
        if data:
            print(f"  SUCCESS for {lbl}!")
            break


################################################################################
# SOURCE: diag_ohlc_prev_days.py
################################################################################
@register("diag_ohlc_prev_days")
def diag_ohlc_prev_days():
    print(f'\n>>> Running clustered script: diag_ohlc_prev_days.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = "https://jtrade.jainam.in:5000/apibinarymarketdata"
    
    res = requests.post(f"{root}/auth/login", json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"}, verify=False)
    token = res.json()['result']['token']
    
    dates = [
        ("Mar 08 2016 09:15:00", "Mar 08 2016 15:30:00", "Yesterday"),
        ("Mar 07 2016 09:15:00", "Mar 07 2016 15:30:00", "Day Before Yesterday"),
        ("Feb 25 2016 09:15:00", "Feb 25 2016 15:30:00", "A long time ago"),
        ("Mar 09 2016 00:00:00", "Mar 09 2016 23:59:59", "Today Full")
    ]
    
    for s, e, l in dates:
        params = {
            "exchangeSegment": 1,
            "exchangeInstrumentID": 2885,
            "startTime": s,
            "endTime": e,
            "compressionValue": 1
        }
        r = requests.get(f"{root}/instruments/ohlc", params=params, headers={"Authorization": token}, verify=False)
        data = r.json().get('result', {}).get('dataReponse', '')
        print(f"{l}: {s} -> {e} | Status {r.status_code} | Data Len: {len(data)}")
        if data:
            print(f"!!! DATA FOUND !!!")


################################################################################
# SOURCE: diag_ohlc_raw.py
################################################################################
@register("diag_ohlc_raw")
def diag_ohlc_raw():
    print(f'\n>>> Running clustered script: diag_ohlc_raw.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = "https://jtrade.jainam.in/apibinarymarketdata" # Standard path without port if 5000 is for different set
    
    print(f"Logging in to {root}...")
    login_url = f"{root}/library/marketdata/login"
    res = requests.post(login_url, json={
        "apiKey": apiKey,
        "secretKey": secretKey,
        "source": "WEB"
    })
    print("Login Status:", res.status_code)
    d = res.json()
    if d.get('type') != 'success':
        print("Login fail:", d)
        exit()
    
    token = d['result']['token']
    print("Token acquired.")
    
    # Test OHLC with raw requests
    url = f"{root}/instruments/ohlc"
    params = {
        "exchangeSegment": 1,
        "exchangeInstrumentID": 26000,
        "startTime": "Mar 09 2016 09:15:00",
        "endTime": "Mar 09 2016 14:00:00",
        "compressionValue": 1
    }
    headers = {"Authorization": token}
    
    print(f"Requesting {url} with {params}...")
    r = requests.get(url, params=params, headers=headers)
    print("OHLC Status:", r.status_code)
    print("OHLC Body:", r.text)


################################################################################
# SOURCE: diag_ohlc_raw_v2.py
################################################################################
@register("diag_ohlc_raw_v2")
def diag_ohlc_raw_v2():
    print(f'\n>>> Running clustered script: diag_ohlc_raw_v2.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    # USE PORT 5000 as per .env
    root = "https://jtrade.jainam.in:5000/apibinarymarketdata" 
    
    print(f"Logging in to {root}...")
    login_url = f"{root}/library/marketdata/login"
    try:
        res = requests.post(login_url, json={
            "apiKey": apiKey,
            "secretKey": secretKey,
            "source": "WEB"
        }, verify=False) # Skip SSL verify if it's a self-signed on 5000
        print("Login Status:", res.status_code)
        d = res.json()
        print("Login Response:", d)
        
        if d.get('type') != 'success':
            exit()
    
        token = d['result']['token']
    
        # Test OHLC
        url = f"{root}/instruments/ohlc"
        # Format: 09-03-2016 09:15:00 (Maybe it likes this on this specific port?)
        # or slashes
        params = {
            "exchangeSegment": 1,
            "exchangeInstrumentID": 26000,
            "startTime": "09/03/2016 09:15:00",
            "endTime": "09/03/2016 14:00:00",
            "compressionValue": 1
        }
        headers = {"Authorization": token}
    
        print(f"Requesting {url} with {params}...")
        r = requests.get(url, params=params, headers=headers, verify=False)
        print("OHLC Status:", r.status_code)
        print("OHLC Body:", r.text)
    
    except Exception as e:
        print("Crash:", e)


################################################################################
# SOURCE: diag_ohlc_raw_v3.py
################################################################################
@register("diag_ohlc_raw_v3")
def diag_ohlc_raw_v3():
    print(f'\n>>> Running clustered script: diag_ohlc_raw_v3.py')
    import os
    import requests
    from dotenv import load_dotenv
    from datetime import datetime, timedelta
    
    load_dotenv()
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = "https://jtrade.jainam.in:5000/apibinarymarketdata"
    
    login_url = f"{root}/library/marketdata/login"
    r = requests.post(login_url, json={"apiKey": apiKey, "secretKey": secretKey, "source": "WEB"}, verify=False)
    token = r.json()['result']['token']
    
    # Simulation day
    target = datetime(2016, 3, 9, 14, 0)
    formats = [
        '%d/%m/%Y %H:%M:%S',
        '%b %d %Y %H:%M:%S',
        '%Y-%m-%d %H:%M:%S'
    ]
    
    for fmt in formats:
        s = (target - timedelta(hours=4)).strftime(fmt)
        e = target.strftime(fmt)
        print(f"Testing Format: {fmt}")
        print(f"  Range: {s} -> {e}")
        
        url = f"{root}/instruments/ohlc"
        p = {
            "exchangeSegment": 1,
            "exchangeInstrumentID": 26000,
            "startTime": s,
            "endTime": e,
            "compressionValue": 1
        }
        res = requests.get(url, params=p, headers={"Authorization": token}, verify=False)
        print(f"  Status: {res.status_code}")
        try:
            data = res.json().get('result', {}).get('dataReponse', '')
            print(f"  Data Size: {len(data)}")
            if data:
                print("  SUCCESS!")
                # Save the successful format
                with open('working_format.txt', 'w') as f: f.write(fmt)
        except:
            print(f"  Error: {res.text}")


################################################################################
# SOURCE: diag_ohlc_raw_v4.py
################################################################################
@register("diag_ohlc_raw_v4")
def diag_ohlc_raw_v4():
    print(f'\n>>> Running clustered script: diag_ohlc_raw_v4.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = "https://jtrade.jainam.in:5000/apibinarymarketdata"
    
    print(f"Logging in to {root}...")
    # Correct login path from library source: /auth/login
    login_url = f"{root}/auth/login"
    res = requests.post(login_url, json={
        "appKey": apiKey,
        "secretKey": secretKey,
        "source": "WEB"
    }, verify=False)
    
    print("Login Status:", res.status_code)
    d = res.json()
    if d.get('type') != 'success':
        print("Login fail:", d)
        # Try /apibinarymarketdata/auth/login (some use this)
        exit()
    
    token = d['result']['token']
    print("Token acquired.")
    
    # Test OHLC
    url = f"{root}/instruments/ohlc"
    # Try Feb 25 2016 (Common replay start)
    params = {
        "exchangeSegment": 1,
        "exchangeInstrumentID": 2885,
        "startTime": "Feb 23 2016 09:15:00",
        "endTime": "Mar 09 2016 15:30:00",
        "compressionValue": 1
    }
    headers = {"Authorization": token}
    
    print(f"Requesting {url} with {params}...")
    r = requests.get(url, params=params, headers=headers, verify=False)
    print("OHLC Status:", r.status_code)
    print("OHLC Body:", r.text)


################################################################################
# SOURCE: diag_ohlc_raw_v5.py
################################################################################
@register("diag_ohlc_raw_v5")
def diag_ohlc_raw_v5():
    print(f'\n>>> Running clustered script: diag_ohlc_raw_v5.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = "https://jtrade.jainam.in:5000/apibinarymarketdata"
    
    res = requests.post(f"{root}/auth/login", json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"}, verify=False)
    token = res.json()['result']['token']
    
    # Current LTT was ~13:49 GMT (approx 19:19 IST)
    # Let's try many formats for NIFTY (26000)
    formats = [
        "09-03-2016 10:00:00",
        "09/03/2016 10:00:00",
        "2016-03-09 10:00:00",
        "Mar 09 2016 10:00:00"
    ]
    
    target_end = "09/03/2016 13:40:00" # Slightly before current LTT
    
    for fmt_start in formats:
        print(f"\nTesting Start Format Prefix: {fmt_start}")
        params = {
            "exchangeSegment": 1,
            "exchangeInstrumentID": 26000,
            "startTime": fmt_start,
            "endTime": "09/03/2016 13:45:00" if '/' in fmt_start else ("09-03-2016 13:45:00" if '-' in fmt_start else "Mar 09 2016 13:45:00"),
            "compressionValue": 1
        }
        r = requests.get(f"{root}/instruments/ohlc", params=params, headers={"Authorization": token}, verify=False)
        print(f"Status: {r.status_code} | Body: {r.text[:200]}")
        if "dataReponse\":\"" in r.text and len(r.json().get('result', {}).get('dataReponse', '')) > 0:
            print("!!! SUCCESS !!!")
            break


################################################################################
# SOURCE: diag_ohlc_scan_day.py
################################################################################
@register("diag_ohlc_scan_day")
def diag_ohlc_scan_day():
    print(f'\n>>> Running clustered script: diag_ohlc_scan_day.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = "https://jtrade.jainam.in:5000/apibinarymarketdata"
    
    res = requests.post(f"{root}/auth/login", json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"}, verify=False)
    token = res.json()['result']['token']
    
    # Simulator Date: Mar 09 2016
    # We'll check every hour from 00:00 to 23:00
    for h in range(24):
        s = f"Mar 09 2016 {h:02}:00:00"
        e = f"Mar 09 2016 {h:02}:59:59"
        params = {
            "exchangeSegment": 1,
            "exchangeInstrumentID": 26000,
            "startTime": s,
            "endTime": e,
            "compressionValue": 1
        }
        r = requests.get(f"{root}/instruments/ohlc", params=params, headers={"Authorization": token}, verify=False)
        data = r.json().get('result', {}).get('dataReponse', '')
        print(f"Hour {h:02}: Status {r.status_code} | Data Len: {len(data)}")
        if data:
            print(f"!!! DATA FOUND IN HOUR {h} !!!")
            break
    else:
        print("Checked all 24 hours of Mar 09 2016. No data.")


################################################################################
# SOURCE: diag_ohlc_standard.py
################################################################################
@register("diag_ohlc_standard")
def diag_ohlc_standard():
    print(f'\n>>> Running clustered script: diag_ohlc_standard.py')
    import os
    from datetime import datetime
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    # DO NOT replace apimarketdata with apibinarymarketdata for this test
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), "WEB", os.getenv("XTS_MARKET_DATA_BASE_URL"))
    
    xts.marketdata_login()
    
    s = "Mar 01 2016 09:15:00"
    e = "Mar 09 2016 15:30:00"
    
    print(f"Testing NIFTY (26000) on STANDARD PATH...")
    res = xts.get_ohlc(1, 26000, s, e, 1)
    data = res.get('result', {}).get('dataReponse', '')
    print(f"  Result: {len(data)}")
    if data:
        print("  SUCCESS!")


################################################################################
# SOURCE: diag_ohlc_v10.py
################################################################################
@register("diag_ohlc_v10")
def diag_ohlc_v10():
    print(f'\n>>> Running clustered script: diag_ohlc_v10.py')
    import os
    from datetime import datetime
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), "WEB", os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    s = "Mar 01 2016 09:15:00"
    e = "Mar 09 2016 15:30:00"
    
    print(f"Testing NIFTY (26000) on Segment 11...")
    res = xts.get_ohlc(11, 26000, s, e, 1)
    data = res.get('result', {}).get('dataReponse', '')
    print(f"  Result: {len(data)}")
    
    print(f"Testing NIFTY (26000) on Segment 1...")
    res = xts.get_ohlc(1, 26000, s, e, 1)
    data = res.get('result', {}).get('dataReponse', '')
    print(f"  Result: {len(data)}")


################################################################################
# SOURCE: diag_ohlc_v2.py
################################################################################
@register("diag_ohlc_v2")
def diag_ohlc_v2():
    print(f'\n>>> Running clustered script: diag_ohlc_v2.py')
    import os
    import json
    from datetime import datetime, timedelta
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = "WEB"
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    xts = XTSConnect(apiKey, secretKey, source, root)
    
    # Binary path adjustment
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): 
                xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    print(f"Logging in to {root}...")
    res = xts.marketdata_login()
    if res.get('type') != 'success':
        print("Login failed!")
        exit()
    
    print("Login Success.")
    
    # Test RELIANCE (2885) and NIFTY (26000)
    targets = [
        (1, 2885, "RELIANCE"),
        (1, 26000, "NIFTY")
    ]
    
    # Current Time Warp (2026 -> 2016)
    now = datetime.now()
    offset = timedelta(days=3652) 
    adj_now = now - offset
    start = adj_now - timedelta(days=5)
    
    for seg, iid, name in targets:
        print(f"\n--- Testing {name} ({iid}) ---")
        
        # Try different formats
        formats = [
            '%b %d %Y %H:%M:%S',
            '%d/%m/%Y %H:%M:%S',
            '%d-%m-%Y %H:%M:%S'
        ]
        
        for fmt in formats:
            s_str = start.strftime(fmt)
            e_str = adj_now.strftime(fmt)
            print(f"Format: {fmt} | Range: {s_str} -> {e_str}")
            
            try:
                r = xts.get_ohlc(
                    exchangeSegment=seg,
                    exchangeInstrumentID=iid,
                    startTime=s_str,
                    endTime=e_str,
                    compressionValue=1
                )
                data = r.get('result', {}).get('dataReponse', '')
                print(f"Status: {r.get('description')} | Data Length: {len(data)}")
                if data:
                    print(f"Sample: {data[:100]}...")
                    break
            except Exception as e:
                print(f"Error for {fmt}: {e}")


################################################################################
# SOURCE: diag_ohlc_v3.py
################################################################################
@register("diag_ohlc_v3")
def diag_ohlc_v3():
    print(f'\n>>> Running clustered script: diag_ohlc_v3.py')
    import os
    import json
    import time
    from datetime import datetime, timedelta
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    print("Loading .env...")
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = "WEB"
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    print(f"API Key: {apiKey[:5]}...")
    print(f"Root: {root}")
    
    xts = XTSConnect(apiKey, secretKey, source, root)
    
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): 
                xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    print("Logging in...")
    try:
        res = xts.marketdata_login()
        print("Login response received.")
        print(res)
    except Exception as e:
        print(f"Login Crash: {e}")
        exit()
    
    if res.get('type') != 'success':
        print("Login failed!")
        exit()
    
    # Try one quote
    print("Fetching quote for Nifty (26000)...")
    try:
        q = xts.get_quote([{'exchangeSegment': 1, 'exchangeInstrumentID': 26000}], xtsMessageCode=1501, publishFormat='JSON')
        print("Quote received.")
        print(q)
    except Exception as e:
        print(f"Quote Crash: {e}")
    
    # Try 2016 date specifically (Simulation year)
    # Simulation replayed data for 2016-03-09 today (Mon Mar 09, 2026 -> Mon Mar 07, 2016?)
    # Wait, let's just try Feb 25 2016 which worked in other tests.
    s_str = "Feb 24 2016 09:15:00"
    e_str = "Feb 24 2016 15:30:00"
    
    print(f"Fetching OHLC for {s_str} to {e_str}...")
    try:
        res = xts.get_ohlc(1, 2885, s_str, e_str, 1)
        print("OHLC Response:")
        print(res)
    except Exception as e:
        print(f"OHLC Crash: {e}")


################################################################################
# SOURCE: diag_ohlc_v4.py
################################################################################
@register("diag_ohlc_v4")
def diag_ohlc_v4():
    print(f'\n>>> Running clustered script: diag_ohlc_v4.py')
    import os
    import json
    import time
    from datetime import datetime, timedelta
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    source = "WEB"
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    
    xts = XTSConnect(apiKey, secretKey, source, root)
    
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): 
                xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    # Current Simulation Date: Mar 09 2016
    s_str = "Mar 07 2016 09:15:00" # Monday
    e_str = "Mar 09 2016 14:00:00" # Wednesday (Now)
    
    print(f"Testing NIFTY (26000) OHLC from {s_str} to {e_str}...")
    res = xts.get_ohlc(1, 26000, s_str, e_str, 1)
    print(f"Status: {res.get('description')} | Data: {len(res.get('result', {}).get('dataReponse', ''))}")
    
    print(f"Testing RELIANCE (2885) OHLC from {s_str} to {e_str}...")
    res = xts.get_ohlc(1, 2885, s_str, e_str, 1)
    print(f"Status: {res.get('description')} | Data: {len(res.get('result', {}).get('dataReponse', ''))}")
    if res.get('result', {}).get('dataReponse'):
        print(res['result']['dataReponse'][:200])


################################################################################
# SOURCE: diag_ohlc_v5.py
################################################################################
@register("diag_ohlc_v5")
def diag_ohlc_v5():
    print(f'\n>>> Running clustered script: diag_ohlc_v5.py')
    import os
    import json
    from datetime import datetime, timedelta
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), os.getenv("XTS_SOURCE", "WEB"), os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    # We found LastTradedTime: 1457529886 (Mar 09 2016)
    adj_now = datetime(2016, 3, 9, 14, 0) # Simulation current state
    start = adj_now - timedelta(days=2)
    
    formats = [
        '%b %d %Y %H:%M:%S', # Mar 09 2026 ...
        '%d/%m/%Y %H:%M:%S', # 09/03/2016 ...
        '%d-%b-%Y %H:%M:%S'  # 09-Mar-2016 ...
    ]
    
    for fmt in formats:
        s = start.strftime(fmt)
        e = adj_now.strftime(fmt)
        print(f"\nFormat: {fmt} | Range: {s} -> {e}")
        res = xts.get_ohlc(1, 26000, s, e, 1)
        print(f"Result: {res.get('description')} | Data: {len(res.get('result', {}).get('dataReponse', ''))}")
        if res.get('result', {}).get('dataReponse'):
            break


################################################################################
# SOURCE: diag_ohlc_v6.py
################################################################################
@register("diag_ohlc_v6")
def diag_ohlc_v6():
    print(f'\n>>> Running clustered script: diag_ohlc_v6.py')
    import os
    import json
    from datetime import datetime
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), os.getenv("XTS_SOURCE", "WEB"), os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    # Replay date is Mar 09 2016 (Confirmed by LastTradedTime)
    s = "Mar 09 2016 09:15:00"
    e = "Mar 09 2016 13:00:00"
    
    print(f"Testing NIFTY (26000) for CURRENT REPLAY DAY: {s} to {e}")
    res = xts.get_ohlc(1, 26000, s, e, 1)
    print(f"Description: {res.get('description')}")
    data = res.get('result', {}).get('dataReponse', '')
    print(f"Data Length: {len(data)}")
    if data:
        print(data[:300])


################################################################################
# SOURCE: diag_ohlc_v7.py
################################################################################
@register("diag_ohlc_v7")
def diag_ohlc_v7():
    print(f'\n>>> Running clustered script: diag_ohlc_v7.py')
    import os
    from datetime import datetime
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), "WEB", os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    for yr in [2016, 2026]:
        s = f"Mar 01 {yr} 09:15:00"
        e = f"Mar 09 {yr} 15:30:00"
        print(f"Testing {yr}: {s} to {e}")
        res = xts.get_ohlc(1, 26000, s, e, 1)
        data = res.get('result', {}).get('dataReponse', '')
        print(f"Result: {res.get('description')} | Data Size: {len(data)}")
        if data:
            print("SUCCESS!")
            break


################################################################################
# SOURCE: diag_ohlc_v8.py
################################################################################
@register("diag_ohlc_v8")
def diag_ohlc_v8():
    print(f'\n>>> Running clustered script: diag_ohlc_v8.py')
    import os
    from datetime import datetime, timedelta
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), "WEB", os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    target_day = datetime(2016, 3, 9)
    
    for i in range(15):
        d = target_day - timedelta(days=i)
        s = d.replace(hour=9, minute=15).strftime('%b %d %Y %H:%M:%S')
        e = d.replace(hour=15, minute=30).strftime('%b %d %Y %H:%M:%S')
        
        print(f"Testing {s}...")
        res = xts.get_ohlc(1, 26000, s, e, 1)
        data = res.get('result', {}).get('dataReponse', '')
        print(f"  Result: {len(data)}")
        if data:
            print(f"  FOUND DATA on {s}!")
            break


################################################################################
# SOURCE: diag_ohlc_v9.py
################################################################################
@register("diag_ohlc_v9")
def diag_ohlc_v9():
    print(f'\n>>> Running clustered script: diag_ohlc_v9.py')
    import os
    from datetime import datetime
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), "WEB", os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    s = "Mar 01 2016 09:15:00"
    e = "Mar 09 2016 15:30:00"
    
    for comp in [1, 60, 1440]:
        print(f"Testing Compression: {comp}")
        res = xts.get_ohlc(1, 26000, s, e, comp)
        data = res.get('result', {}).get('dataReponse', '')
        print(f"  Result: {len(data)}")
        if data:
            print("  SUCCESS!")
            break


################################################################################
# SOURCE: check_config.py
################################################################################
@register("check_config")
def check_config():
    print(f'\n>>> Running clustered script: check_config.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = "https://jtrade.jainam.in:5000/apibinarymarketdata"
    
    res = requests.post(f"{root}/auth/login", json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"}, verify=False)
    token = res.json()['result']['token']
    
    print("Fetching Market Config...")
    r = requests.get(f"{root}/config/clientConfig", headers={"Authorization": token}, verify=False)
    print(r.text)


################################################################################
# SOURCE: check_indices.py
################################################################################
@register("check_indices")
def check_indices():
    print(f'\n>>> Running clustered script: check_indices.py')
    import os
    import requests
    from dotenv import load_dotenv
    
    load_dotenv()
    
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    root = "https://jtrade.jainam.in:5000/apibinarymarketdata"
    
    res = requests.post(f"{root}/auth/login", json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"}, verify=False)
    token = res.json()['result']['token']
    
    print("Fetching Index List for Segment 1...")
    r = requests.get(f"{root}/instruments/indexlist", params={"exchangeSegment": 1}, headers={"Authorization": token}, verify=False)
    print(r.text)
    
    print("\nFetching Index List for Segment 11...")
    r = requests.get(f"{root}/instruments/indexlist", params={"exchangeSegment": 11}, headers={"Authorization": token}, verify=False)
    print(r.text)


################################################################################
# SOURCE: check_ltt.py
################################################################################
@register("check_ltt")
def check_ltt():
    print(f'\n>>> Running clustered script: check_ltt.py')
    import os
    import json
    from datetime import datetime
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), "WEB", os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    instr = [
        {'exchangeSegment': 1, 'exchangeInstrumentID': 26000}, # Nifty
        {'exchangeSegment': 1, 'exchangeInstrumentID': 2885}   # Reliance
    ]
    
    res = xts.get_quote(instr, xtsMessageCode=1501, publishFormat='JSON')
    if 'result' in res and 'listQuotes' in res['result']:
        for q_str in res['result']['listQuotes']:
            q = json.loads(q_str)
            ltt = q.get('LastTradedTime')
            if ltt:
                dt = datetime.fromtimestamp(ltt)
                print(f"ID: {q['ExchangeInstrumentID']} | LTT: {ltt} | Human: {dt}")
            else:
                print(f"ID: {q['ExchangeInstrumentID']} | No LTT")
    else:
        print("Quote failed or result empty.")


################################################################################
# SOURCE: check_master_reliance.py
################################################################################
@register("check_master_reliance")
def check_master_reliance():
    print(f'\n>>> Running clustered script: check_master_reliance.py')
    import os
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), "WEB", os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    res = xts.get_master(["NSECM"])
    if 'result' in res:
        m = res['result']
        for line in m.split('\n')[:100]:
            if '2885' in line:
                print(line)


################################################################################
# SOURCE: check_master_reliance_v2.py
################################################################################
@register("check_master_reliance_v2")
def check_master_reliance_v2():
    print(f'\n>>> Running clustered script: check_master_reliance_v2.py')
    import os
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), "WEB", os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    res = xts.get_master(["NSECM"])
    if 'result' in res:
        m = res['result']
        found = False
        for line in m.split('\n'):
            if '|2885|' in line:
                print(f"FOUND: {line}")
                found = True
                break
        if not found:
            print("2885 NOT FOUND in NSECM")


################################################################################
# SOURCE: check_nifty_live.py
################################################################################
@register("check_nifty_live")
def check_nifty_live():
    print(f'\n>>> Running clustered script: check_nifty_live.py')
    import os
    import json
    from dotenv import load_dotenv
    from xts_api_client.xts_connect import XTSConnect
    
    load_dotenv()
    
    xts = XTSConnect(os.getenv("XTS_MARKET_DATA_API_KEY"), os.getenv("XTS_MARKET_DATA_API_SECRET"), os.getenv("XTS_SOURCE", "WEB"), os.getenv("XTS_MARKET_DATA_BASE_URL"))
    if hasattr(xts, '_routes'):
        for k, v in xts._routes.items():
            if '/apimarketdata' in str(v): xts._routes[k] = v.replace('/apimarketdata', '/apibinarymarketdata')
    
    xts.marketdata_login()
    
    res = xts.get_quote([{'exchangeSegment': 1, 'exchangeInstrumentID': 26000}], 1501, 'JSON')
    q = json.loads(res['result']['listQuotes'][0])
    print(f"NIFTY PRICE: {q['LastTradedPrice']}")
    print(f"NIFTY TIME: {q['LastTradedTime']}")
    print(f"NIFTY DATE: {datetime.fromtimestamp(q['LastTradedTime'])}")


################################################################################
# SOURCE: check_state.py
################################################################################
@register("check_state")
def check_state():
    print(f'\n>>> Running clustered script: check_state.py')
    import os
    import json
    from datetime import datetime
    from xts_api_client.xts_connect import XTSConnect
    from dotenv import load_dotenv
    
    load_dotenv()
    xts = XTSConnect(os.getenv("XTS_INTERACTIVE_API_KEY"), os.getenv("XTS_INTERACTIVE_API_SECRET"), os.getenv("XTS_SOURCE", "WEB"), os.getenv("XTS_INTERACTIVE_BASE_URL"))
    
    print("Interactive Login...")
    res = xts.interactive_login()
    print(res)
    
    if res.get('type') == 'success':
        print("Fetching Order Book...")
        orders = xts.get_order_book()
        print("Orders:", len(orders.get('result', [])))
        if orders.get('result'):
            print("Latest Order Sample:", orders['result'][0])
            
        print("\nFetching Positions...")
        pos = xts.get_position_netwise()
        print("Positions:", len(pos.get('result', [])))


################################################################################
# SOURCE: brute_formats.py
################################################################################
@register("brute_formats")
def brute_formats():
    print(f'\n>>> Running clustered script: brute_formats.py')
    import os
    import requests
    from datetime import datetime, timedelta
    from dotenv import load_dotenv
    load_dotenv()
    
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    
    login_url = f"{root}/apibinarymarketdata/auth/login"
    resp = requests.post(login_url, json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"})
    token = resp.json()['result']['token']
    
    headers = {"Authorization": token, "Content-Type": "application/json"}
    
    formats = [
        "%b %d %Y %H:%M:%S",   # Feb 25 2016
        "%d-%m-%Y %H:%M:%S",   # 25-02-2016
        "%Y-%m-%d %H:%M:%S",   # 2016-02-25
        "%d %b %Y %H:%M:%S",   # 25 Feb 2016
        "%d/%m/%Y %H:%M:%S"    # 25/02/2016
    ]
    
    # Try 2016-02-25 (A Thursday)
    base_dt = datetime(2016, 2, 25, 10, 0)
    end_dt = datetime(2016, 2, 25, 15, 0)
    
    for fmt in formats:
        s = base_dt.strftime(fmt)
        e = end_dt.strftime(fmt)
        params = {
            'exchangeSegment': 1,
            'exchangeInstrumentID': 26000,
            'startTime': s,
            'endTime': e,
            'compressionValue': 1
        }
        url = f"{root}/apibinarymarketdata/instruments/ohlc"
        try:
            r = requests.get(url, params=params, headers=headers)
            res = r.json()
            print(f"Format: {fmt} -> {s} | Status: {r.status_code} | Desc: {res.get('description')} | Data: {len(res.get('result', {}).get('dataReponse', ''))}")
        except:
            print(f"Format: {fmt} -> Error")


################################################################################
# SOURCE: brute_ohlc.py
################################################################################
@register("brute_ohlc")
def brute_ohlc():
    print(f'\n>>> Running clustered script: brute_ohlc.py')
    import os
    import requests
    from dotenv import load_dotenv
    load_dotenv()
    
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    
    # 1. Login
    login_url = f"{root}/apibinarymarketdata/auth/login"
    resp = requests.post(login_url, json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"})
    token = resp.json()['result']['token']
    
    headers = {"Authorization": token, "Content-Type": "application/json"}
    params = {
        'exchangeSegment': 1,
        'exchangeInstrumentID': 26000,
        'startTime': 'Feb 25 2016 09:15:00',
        'endTime': 'Feb 25 2016 15:30:00',
        'compressionValue': 60
    }
    
    paths = [
        "/apibinarymarketdata/instruments/ohlc",
        "/apibinarymarketdata/instruments/history",
        "/apibinarymarketdata/instruments/ohlc/history",
        "/apibinarymarketdata/instruments/master/ohlc"
    ]
    
    for path in paths:
        url = f"{root}{path}"
        print(f"Testing {url}...")
        try:
            r = requests.get(url, params=params, headers=headers)
            print(f"Status: {r.status_code}")
            if r.status_code == 200:
                data = r.json()
                resp_str = data.get('result', {}).get('dataReponse', '')
                print(f"Data Length: {len(resp_str)}")
                if resp_str: print(f"Sample: {resp_str[:100]}")
            else:
                print(f"Error: {r.text[:100]}")
        except Exception as e:
            print(f"Exception: {e}")


################################################################################
# SOURCE: brute_scan_ohlc.py
################################################################################
@register("brute_scan_ohlc")
def brute_scan_ohlc():
    print(f'\n>>> Running clustered script: brute_scan_ohlc.py')
    import os
    import requests
    import json
    import re
    from dotenv import load_dotenv
    load_dotenv()
    
    root = os.getenv("XTS_MARKET_DATA_BASE_URL")
    apiKey = os.getenv("XTS_MARKET_DATA_API_KEY")
    secretKey = os.getenv("XTS_MARKET_DATA_API_SECRET")
    
    # 1. Login
    login_url = f"{root}/apibinarymarketdata/auth/login"
    resp = requests.post(login_url, json={"appKey": apiKey, "secretKey": secretKey, "source": "WEB"})
    token = resp.json()['result']['token']
    headers = {"Authorization": token, "Content-Type": "application/json"}
    
    # 2. Get Master for NSECM
    master = requests.post(f"{root}/apibinarymarketdata/instruments/master", 
                           headers=headers, 
                           json={"exchangeSegmentList": ["NSECM"]}).json()['result']
    
    # Find instrument IDs
    matches = re.findall(r'\|(\d+)\|', master)
    print(f"Found {len(matches)} instruments. Testing first 50...")
    
    # 3. Scan
    for m in matches[:50]:
        iid = int(m)
        # Testing for Feb 24 (Wednesday) as history
        params = {
            'exchangeSegment': 1,
            'exchangeInstrumentID': iid,
            'startTime': '24/02/2016 09:15:00',
            'endTime': '24/02/2016 15:30:00',
            'compressionValue': 60
        }
        r = requests.get(f"{root}/apibinarymarketdata/instruments/ohlc", params=params, headers=headers).json()
        if r.get('result', {}).get('dataReponse'):
            print(f"!!! FOUND DATA for IID {iid} !!!")
            print(f"Sample: {r['result']['dataReponse'][:100]}")
            break
    else:
        print("Done scanning 50 instruments. No dataReponse found in any.")


if __name__ == "__main__":
    if len(sys.argv) > 1:
        target = sys.argv[1]
        if target in SCRIPTS:
            try:
                SCRIPTS[target]()
            except Exception as e:
                print(f"Error running {target}: {e}")
        else:
            print(f"Script '{target}' not found in cluster.")
            print("Available scripts:", ", ".join(sorted(SCRIPTS.keys())))
    else:
        print("Usage: python legacy_scripts_cluster.py <script_name>")
        print("Available scripts:", ", ".join(sorted(SCRIPTS.keys())))
