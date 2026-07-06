# This py script is for adhoc historical data import for Forex pairs
# Reads forex symbols from dbo.forex_master where process_flag='Y' and fetches specified number of days
# Uses OANDA v20 REST API for accurate forex data
import os
import pandas as pd
import pyodbc
import requests
from datetime import datetime, timedelta
import time
from dotenv import load_dotenv
import sys

# Fix Windows console encoding (charmap) — without this, emoji in print statements
# crash under cp1252 consoles (e.g. Task Scheduler / plain cmd)
if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')
if hasattr(sys.stderr, 'reconfigure'):
    sys.stderr.reconfigure(encoding='utf-8', errors='replace')

load_dotenv()

# SQL Server Connection Details
server = "localhost\\MSSQLSERVER01"
database = "stockdata_db"
source_table = "forex_master"
target_table = "forex_hist_data"

# OANDA v20 REST API Configuration
OANDA_API_TOKEN = os.getenv("OANDA_API_TOKEN")
if not OANDA_API_TOKEN:
    print("❌ OANDA_API_TOKEN not found in .env file. Exiting.")
    exit()
OANDA_ENVIRONMENT = os.getenv("OANDA_ENVIRONMENT", "practice")  # "practice" or "live"
OANDA_BASE_URL = (
    "https://api-fxpractice.oanda.com" if OANDA_ENVIRONMENT == "practice"
    else "https://api-fxtrade.oanda.com"
)

# Configuration - Change these as needed
DAYS_TO_FETCH = 365  # Number of days of historical data to fetch
BATCH_SIZE = 50      # Commit after every N records
API_WAIT_TIME = 1    # OANDA allows 120 req/s; small delay between pairs is sufficient

# Connect to SQL Server
try:
    conn = pyodbc.connect(
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={server};"
        f"DATABASE={database};"
        f"Trusted_Connection=yes;"
    )
    cursor = conn.cursor()
    print("✅ Connected to SQL Server successfully.")
except Exception as e:
    print("❌ Connection failed:", e)
    exit()

# Fetch forex symbols with process_flag = 'Y' from master table
try:
    cursor.execute(f"""
        SELECT symbol, currency_from, currency_to, yfinance_symbol 
        FROM {source_table} 
        WHERE process_flag = 'Y'
        ORDER BY symbol
    """)
    forex_symbols = cursor.fetchall()
    
    if not forex_symbols:
        print("❌ No forex symbols found with process_flag='Y' in master table.")
        print("💡 Please update forex_master table: UPDATE forex_master SET process_flag='Y' WHERE symbol='AUDUSD'")
        exit()
    
    print(f"📊 Found {len(forex_symbols)} forex pairs to process (process_flag='Y').")
    print(f"📅 Fetching last {DAYS_TO_FETCH} days of historical data using OANDA v20 REST API...")
except Exception as e:
    print("❌ Failed to fetch forex symbols:", e)
    exit()

# Function to fetch forex data from OANDA v20 REST API
def fetch_forex_data_oanda(from_currency, to_currency, api_token, days_back=365, oanda_base_url=None):
    """
    Fetch forex daily mid-price candles from OANDA v20 REST API for a historical date range.
    Daily bars are aligned to 17:00 New York time (standard forex NY close convention).

    Parameters:
    -----------
    from_currency : str
        Base currency (e.g., 'AUD', 'EUR')
    to_currency : str
        Quote currency (e.g., 'USD')
    api_token : str
        OANDA v20 personal access token
    days_back : int
        Number of days of historical data to fetch
    oanda_base_url : str
        OANDA API base URL (practice or live environment)

    Returns:
    --------
    pd.DataFrame with columns: trading_date, open_price, high_price, low_price, close_price, volume
    """
    # OANDA instrument format: EUR_USD, GBP_USD, etc.
    instrument = f"{from_currency}_{to_currency}"
    from_dt = (datetime.now() - timedelta(days=days_back)).strftime('%Y-%m-%dT00:00:00Z')
    to_dt = datetime.now().strftime('%Y-%m-%dT00:00:00Z')

    url = f"{oanda_base_url}/v3/instruments/{instrument}/candles"
    headers = {
        'Authorization': f'Bearer {api_token}',
        'Accept-Datetime-Format': 'RFC3339',
    }
    # OANDA returns max 5000 candles per request — one call covers up to ~19 years of daily bars
    params = {
        'price': 'M',                          # Mid prices (bid/ask average)
        'granularity': 'D',                    # Daily bars
        'from': from_dt,
        'to': to_dt,
        'dailyAlignment': '17',                # 5pm NY close convention
        'alignmentTimezone': 'America/New_York',
    }

    for attempt in range(3):
        try:
            response = requests.get(url, headers=headers, params=params, timeout=30)

            if response.status_code == 429:
                wait = 60 * (attempt + 1)
                print(f"  ⚠️  Rate limited (429). Waiting {wait}s before retry {attempt + 1}/3...")
                time.sleep(wait)
                continue

            if response.status_code == 401:
                print(f"  ❌ OANDA 401 Unauthorized — check OANDA_API_TOKEN in .env")
                return pd.DataFrame()

            if response.status_code == 404:
                print(f"  ❌ OANDA 404 — instrument {instrument} not found or not supported on this account")
                return pd.DataFrame()

            response.raise_for_status()
            data = response.json()

            # Filter to complete candles only (incomplete = still forming in current session)
            candles = [c for c in data.get('candles', []) if c.get('complete', False)]

            if not candles:
                print(f"  ❌ No data returned from OANDA for {from_currency}/{to_currency}")
                return pd.DataFrame()

            records = []
            for candle in candles:
                # Daily bars are anchored to 17:00 New York time, so a bar starting
                # 5pm NY on day D represents trading day D+1.
                # pd.Timestamp handles OANDA's nanosecond-precision RFC3339 timestamps,
                # which datetime.fromisoformat cannot parse
                candle_start = pd.Timestamp(candle['time']).tz_convert('America/New_York')
                trading_date = candle_start.date() + timedelta(days=1)
                mid = candle['mid']
                records.append({
                    'trading_date': trading_date,
                    'open_price': float(mid['o']),
                    'high_price': float(mid['h']),
                    'low_price': float(mid['l']),
                    'close_price': float(mid['c']),
                    'volume': int(candle.get('volume', 0))  # Tick volume (price tick count)
                })

            df = pd.DataFrame(records)
            df = df.sort_values('trading_date').reset_index(drop=True)
            return df

        except requests.exceptions.Timeout:
            print(f"  ❌ Request timeout (attempt {attempt + 1}/3)")
        except Exception as e:
            print(f"  ❌ Error fetching data: {e}")
            return pd.DataFrame()

    print(f"  ❌ All retries exhausted for {from_currency}/{to_currency}")
    return pd.DataFrame()

# Process each forex pair
total_records = 0
success_count = 0
error_count = 0
update_count = 0
insert_count = 0

for idx, (symbol, currency_from, currency_to, yfinance_symbol) in enumerate(forex_symbols, 1):
    try:
        print(f"\n{'='*70}")
        print(f"[{idx}/{len(forex_symbols)}] 🔄 Processing {symbol} ({currency_from}/{currency_to})...")
        print(f"{'='*70}")
        
        # Fetch data from OANDA
        hist = fetch_forex_data_oanda(currency_from, currency_to, OANDA_API_TOKEN, DAYS_TO_FETCH, OANDA_BASE_URL)
        
        if hist.empty:
            print(f"  ⚠️  No data found for {symbol}. Skipping...")
            error_count += 1
            continue
        
        print(f"  📈 Retrieved {len(hist)} trading days of data")
        print(f"  📅 Date range: {hist['trading_date'].min()} to {hist['trading_date'].max()}")
        
        # Process each day's data
        record_count = 0
        for _, row in hist.iterrows():
            try:
                trading_date = row['trading_date']
                open_price = row['open_price']
                high_price = row['high_price']
                low_price = row['low_price']
                close_price = row['close_price']
                volume = row['volume']
                
                # Calculate previous close and daily change
                previous_close = None
                daily_change = None
                daily_change_pct = None
                if record_count > 0:
                    # Get previous row for previous_close calculation
                    prev_idx = record_count - 1
                    if prev_idx >= 0:
                        previous_close = hist.iloc[prev_idx]['close_price'] if prev_idx < len(hist) else None
                        if close_price and previous_close:
                            daily_change = close_price - previous_close
                            daily_change_pct = (daily_change / previous_close) * 100
                
                # Check if record already exists
                cursor.execute(f"""
                    SELECT COUNT(*) FROM {target_table} 
                    WHERE symbol = ? AND trading_date = ?
                """, (symbol, trading_date))
                
                exists = cursor.fetchone()[0]
                
                if exists > 0:
                    # Update existing record
                    update_query = f"""
                    UPDATE {target_table}
                    SET 
                        currency_from = ?,
                        currency_to = ?,
                        open_price = ?,
                        high_price = ?,
                        low_price = ?,
                        close_price = ?,
                        volume = ?,
                        daily_change = ?,
                        daily_change_pct = ?,
                        previous_close = ?,
                        exchange = 'CCY',
                        market_state = 'REGULAR',
                        created_date = GETDATE()
                    WHERE symbol = ? AND trading_date = ?
                    """
                    cursor.execute(update_query, (
                        currency_from, currency_to,
                        open_price, high_price, low_price, close_price, volume,
                        daily_change, daily_change_pct, previous_close,
                        symbol, trading_date
                    ))
                    update_count += 1
                else:
                    # Insert new record
                    insert_query = f"""
                    INSERT INTO {target_table} (
                        symbol, currency_from, currency_to, trading_date,
                        open_price, high_price, low_price, close_price, volume,
                        daily_change, daily_change_pct, previous_close,
                        exchange, market_state, created_date
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'CCY', 'REGULAR', GETDATE())
                    """
                    cursor.execute(insert_query, (
                        symbol, currency_from, currency_to, trading_date,
                        open_price, high_price, low_price, close_price, volume,
                        daily_change, daily_change_pct, previous_close
                    ))
                    insert_count += 1
                
                record_count += 1
                
                # Commit in batches for better performance
                if record_count % BATCH_SIZE == 0:
                    conn.commit()
                    print(f"  💾 Committed {record_count}/{len(hist)} records...")
                
            except Exception as row_error:
                print(f"  ❌ Error processing record for {trading_date}: {str(row_error)}")
                continue
        
        # Final commit for this symbol
        conn.commit()
        total_records += record_count
        success_count += 1
        
        print(f"  ✅ Completed {symbol}: {record_count} records processed")
        print(f"    📊 Inserts: {insert_count} | Updates: {update_count}")
        
        # Reset flag after successful processing
        try:
            cursor.execute(f"""
                UPDATE {source_table}
                SET process_flag = 'N'
                WHERE symbol = ?
            """, (symbol,))
            conn.commit()
            print(f"    🚩 Reset process_flag to 'N' for {symbol}")
        except Exception as flag_error:
            print(f"    ⚠️  Could not reset flag: {str(flag_error)}")
        
        # Rate limiting - minimal wait between pairs for OANDA
        if idx < len(forex_symbols):
            print(f"  ⏳ Waiting {API_WAIT_TIME} second (rate limit)...")
            time.sleep(API_WAIT_TIME)
        
    except Exception as e:
        print(f"  ❌ Error processing {symbol}: {str(e)}")
        error_count += 1
        conn.rollback()
        continue

# Close connection
cursor.close()
conn.close()

# Final Summary
print("\n" + "="*70)
print("📊 FOREX HISTORICAL DATA IMPORT SUMMARY (OANDA v20 REST API)")
print("="*70)
print(f"✅ Symbols successfully processed: {success_count}/{len(forex_symbols)}")
print(f"❌ Symbols with errors: {error_count}")
print(f"📝 Total records processed: {total_records}")
print(f"  ➕ New records inserted: {insert_count}")
print(f"  🔄 Existing records updated: {update_count}")
print(f"📅 Historical period: Last {DAYS_TO_FETCH} days")
print(f"🔑 API Source: OANDA v20 REST API ({OANDA_ENVIRONMENT})")
print("="*70)
print("\n💡 TIPS:")
print("   • Set process_flag='Y' in forex_master for symbols you want to process")
print("     Example: UPDATE forex_master SET process_flag='Y' WHERE symbol IN ('EURUSD', 'GBPUSD')")
print("   • OANDA fetches the full date range in a single API call per pair (max 5000 candles)")
print("   • Prices are mid (bid/ask average), daily bars aligned to 5pm New York close\n")
