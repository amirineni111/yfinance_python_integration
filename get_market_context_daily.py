"""
Market Context Daily ETL Script
================================
Fetches daily market regime, volatility, index returns, sector ETF data,
and treasury yields from yfinance → market_context_daily table in SQL Server.

This data is consumed by all 3 ML pipelines (NASDAQ, NSE, Forex) as additional
features for improved prediction accuracy.

Usage:
    python get_market_context_daily.py              # Incremental (fetch missing dates)
    python get_market_context_daily.py --backfill   # Full 2-year historical load

Schedule: Run daily BEFORE ML pipelines (added as step 0 in run_all_data_fetch.bat)
"""

import yfinance as yf
import pandas as pd
import numpy as np
import pyodbc
import argparse
import logging
import sys
import os
import time
from datetime import datetime, timedelta

# ============================================================
# Configuration
# ============================================================

server = "localhost\\MSSQLSERVER01"
database = "stockdata_db"
target_table = "market_context_daily"

# Setup logging
log_dir = "logs"
if not os.path.exists(log_dir):
    os.makedirs(log_dir)

log_file = os.path.join(log_dir, "market_context_daily.log")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_file),
        logging.StreamHandler()  # Also output to console
    ]
)
logger = logging.getLogger(__name__)

# Tickers to download (grouped by category)
GLOBAL_TICKERS = {
    # Volatility indices
    '^VIX': 'vix',
    '^INDIAVIX': 'india_vix',
    # Major indices
    '^GSPC': 'sp500',
    '^IXIC': 'nasdaq_comp',
    '^NSEI': 'nifty50',
    # Currency / Rates
    'DX-Y.NYB': 'dxy',
    '^TNX': 'us_10y_yield',
}

US_SECTOR_ETFS = {
    'XLK': 'xlk',   # Technology
    'XLF': 'xlf',   # Financials
    'XLE': 'xle',   # Energy
    'XLV': 'xlv',   # Healthcare
    'XLI': 'xli',   # Industrials
    'XLC': 'xlc',   # Communication Services
    'XLY': 'xly',   # Consumer Discretionary
    'XLP': 'xlp',   # Consumer Staples
    'XLB': 'xlb',   # Basic Materials
    'XLRE': 'xlre',  # Real Estate
    'XLU': 'xlu',   # Utilities
}

INDIA_SECTOR_INDICES = {
    '^CNXIT': 'nifty_it',
    '^NSEBANK': 'nifty_bank',
    '^CNXPHARMA': 'nifty_pharma',
    # Yahoo stopped serving history for ^CNXAUTO / ^CNXFMCG (only the latest day,
    # so returns were always NULL since 2026-07-20). Use the tracking ETFs instead
    # (return correlation vs index: AUTOBEES 0.993, FMCGIETF 0.952).
    'AUTOBEES.NS': 'nifty_auto',
    'FMCGIETF.NS': 'nifty_fmcg',
}

# All tickers combined
ALL_TICKERS = {**GLOBAL_TICKERS, **US_SECTOR_ETFS, **INDIA_SECTOR_INDICES}

# India tickers whose daily bar can lag on Yahoo (see fill_lagging_india_closes)
INDIA_TICKERS = ['^INDIAVIX', '^NSEI', *INDIA_SECTOR_INDICES]

# Backfill period
BACKFILL_DAYS = 730  # ~2 years

# Re-download tickers that failed (e.g. yfinance timeouts) this many times
DOWNLOAD_RETRIES = 3
RETRY_DELAY_SEC = 10

# ============================================================
# Table DDL
# ============================================================

CREATE_TABLE_SQL = f"""
IF NOT EXISTS (SELECT * FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = '{target_table}')
BEGIN
    CREATE TABLE {target_table} (
        trading_date DATE PRIMARY KEY,
        -- Volatility indices
        vix_close FLOAT NULL,
        vix_change_pct FLOAT NULL,
        india_vix_close FLOAT NULL,
        india_vix_change_pct FLOAT NULL,
        -- Major indices
        sp500_close FLOAT NULL,
        sp500_return_1d FLOAT NULL,
        nasdaq_comp_close FLOAT NULL,
        nasdaq_comp_return_1d FLOAT NULL,
        nifty50_close FLOAT NULL,
        nifty50_return_1d FLOAT NULL,
        -- Currency / Rates
        dxy_close FLOAT NULL,
        dxy_return_1d FLOAT NULL,
        us_10y_yield_close FLOAT NULL,
        us_10y_yield_change FLOAT NULL,
        -- US Sector ETF returns (1-day)
        xlk_return_1d FLOAT NULL,
        xlf_return_1d FLOAT NULL,
        xle_return_1d FLOAT NULL,
        xlv_return_1d FLOAT NULL,
        xli_return_1d FLOAT NULL,
        xlc_return_1d FLOAT NULL,
        xly_return_1d FLOAT NULL,
        xlp_return_1d FLOAT NULL,
        xlb_return_1d FLOAT NULL,
        xlre_return_1d FLOAT NULL,
        xlu_return_1d FLOAT NULL,
        -- India Sector Index returns (1-day)
        nifty_it_return_1d FLOAT NULL,
        nifty_bank_return_1d FLOAT NULL,
        nifty_pharma_return_1d FLOAT NULL,
        nifty_auto_return_1d FLOAT NULL,
        nifty_fmcg_return_1d FLOAT NULL,
        -- Metadata
        data_fetched_at DATETIME DEFAULT GETDATE()
    );
    
    CREATE INDEX IX_{target_table}_date ON {target_table} (trading_date);
END
"""

# ============================================================
# Functions
# ============================================================

def connect_db():
    """Connect to SQL Server with Windows auth."""
    try:
        conn = pyodbc.connect(
            f"DRIVER={{ODBC Driver 17 for SQL Server}};"
            f"SERVER={server};"
            f"DATABASE={database};"
            f"Trusted_Connection=yes;"
        )
        logger.info("Connected to SQL Server")
        return conn
    except Exception as e:
        logger.error(f"Failed to connect to SQL Server: {e}")
        exit(1)


def ensure_table(conn):
    """Create market_context_daily table if it doesn't exist."""
    cursor = conn.cursor()
    cursor.execute(CREATE_TABLE_SQL)
    conn.commit()
    logger.info(f"Table '{target_table}' ready")


def get_last_date(conn):
    """Get the most recent trading_date in the table."""
    cursor = conn.cursor()
    cursor.execute(f"SELECT MAX(trading_date) FROM {target_table}")
    result = cursor.fetchone()[0]
    return result


def fetch_closes(tickers, start_date, end_date):
    """Batch-download tickers from yfinance; return {yf_ticker: Close series} for tickers with data."""
    try:
        raw = yf.download(
            ' '.join(tickers),
            start=start_date.strftime('%Y-%m-%d'),
            end=end_date.strftime('%Y-%m-%d'),
            interval='1d',
            group_by='ticker',
            auto_adjust=True,
            threads=True,
        )
    except Exception as e:
        logger.error(f"yfinance download failed: {e}")
        return {}

    closes = {}
    if raw.empty:
        return closes

    for yf_ticker in tickers:
        # Handle multi-ticker download column structure
        if isinstance(raw.columns, pd.MultiIndex):
            if yf_ticker not in raw.columns.get_level_values(0):
                continue
            ticker_data = raw[yf_ticker]
        else:
            ticker_data = raw

        if 'Close' not in ticker_data.columns:
            continue

        # Keep only this ticker's own trading days. The batch index is the union of
        # US and India calendars, so without dropna a holiday in one market (e.g.
        # NSE open, US closed) made the other market's next-day return NaN.
        close = ticker_data['Close'].astype(float).dropna()
        if not close.empty:
            closes[yf_ticker] = close

    return closes


def fill_lagging_india_closes(closes):
    """Fill India sessions missing from Yahoo's daily bars with the last 5-min bar close.

    Yahoo often hasn't published the India daily bar for today by the time this runs
    (4:25 PM ET), so the NSE ML pipeline scored on NULL/stale India context. Intraday
    bars are available (Nifty/sector last bar == official close; India VIX within ~1%).
    These values are provisional: the next run's 7-day lookback overwrites them with
    the official daily close.
    """
    try:
        intra = yf.download(
            ' '.join(INDIA_TICKERS),
            period='5d',
            interval='5m',
            group_by='ticker',
            auto_adjust=True,
            threads=True,
        )
    except Exception as e:
        logger.warning(f"Intraday download failed, skipping India same-day fallback: {e}")
        return

    if intra.empty or not isinstance(intra.columns, pd.MultiIndex):
        return

    for yf_ticker in INDIA_TICKERS:
        daily = closes.get(yf_ticker)
        # Only extend an existing daily series; never replace official closes
        if daily is None or yf_ticker not in intra.columns.get_level_values(0):
            continue

        bars = intra[yf_ticker]['Close'].dropna()
        if bars.empty:
            continue
        if bars.index.tz is None:
            bars.index = bars.index.tz_localize('UTC')
        bars.index = bars.index.tz_convert('Asia/Kolkata')

        session_close = bars.groupby(bars.index.date).last()
        session_close.index = pd.to_datetime(session_close.index)
        session_close = session_close[session_close.index > daily.index.max()]
        if session_close.empty:
            continue

        closes[yf_ticker] = pd.concat([daily, session_close]).astype(float)
        dates = ', '.join(str(d.date()) for d in session_close.index)
        logger.warning(f"{yf_ticker}: daily bar not yet published for {dates}, using provisional intraday close")


def download_data(start_date, end_date):
    """Batch-download all tickers from yfinance, retrying any that failed."""
    all_yf_tickers = list(ALL_TICKERS.keys())

    logger.info(f"Downloading {len(all_yf_tickers)} tickers from {start_date} to {end_date}")
    logger.info(f"Tickers: {' '.join(all_yf_tickers)}")

    closes = fetch_closes(all_yf_tickers, start_date, end_date)

    for attempt in range(1, DOWNLOAD_RETRIES + 1):
        missing = [t for t in all_yf_tickers if t not in closes]
        if not missing:
            break
        logger.warning(f"Retry {attempt}/{DOWNLOAD_RETRIES} for {len(missing)} failed tickers: {' '.join(missing)}")
        time.sleep(RETRY_DELAY_SEC)
        closes.update(fetch_closes(missing, start_date, end_date))

    if not closes:
        logger.warning("No data returned from yfinance")
        return pd.DataFrame()

    fill_lagging_india_closes(closes)

    # Build a clean DataFrame with one row per trading date (union of all markets)
    result = pd.DataFrame(index=pd.concat(closes, axis=1).sort_index().index)
    result.index.name = 'trading_date'

    for yf_ticker, col_prefix in ALL_TICKERS.items():
        try:
            if yf_ticker not in closes:
                logger.warning(f"{yf_ticker} ({col_prefix}): no data after {DOWNLOAD_RETRIES} retries, skipping")
                continue

            close = closes[yf_ticker]

            # For volatility indices and yield: store close + daily change
            if col_prefix in ('vix', 'india_vix'):
                result[f'{col_prefix}_close'] = close
                result[f'{col_prefix}_change_pct'] = close.pct_change(fill_method=None) * 100

            elif col_prefix == 'us_10y_yield':
                result[f'{col_prefix}_close'] = close
                result[f'{col_prefix}_change'] = close.diff()

            elif col_prefix in ('sp500', 'nasdaq_comp', 'nifty50', 'dxy'):
                result[f'{col_prefix}_close'] = close
                result[f'{col_prefix}_return_1d'] = close.pct_change(fill_method=None) * 100

            else:
                # Sector ETFs and India sector indices — just 1-day return
                result[f'{col_prefix}_return_1d'] = close.pct_change(fill_method=None) * 100

        except Exception as e:
            print(f"  ⚠️  {yf_ticker} ({col_prefix}): Error processing — {e}")

    # Drop rows where ALL data columns are NaN
    data_cols = [c for c in result.columns if c != 'trading_date']
    result = result.dropna(how='all', subset=data_cols if data_cols else None)

    logger.info(f"Downloaded {len(result)} trading days of market context data")
    return result


def insert_data(conn, df):
    """Insert new rows and update existing rows with NULL columns."""
    if df.empty:
        logger.warning("No data to insert")
        return

    cursor = conn.cursor()

    # Get existing dates and their NULL columns
    cursor.execute(f"SELECT trading_date FROM {target_table}")
    existing_dates = set(row[0] for row in cursor.fetchall())

    # Column order must match INSERT statement
    db_columns = [
        'trading_date',
        # Volatility
        'vix_close', 'vix_change_pct',
        'india_vix_close', 'india_vix_change_pct',
        # Indices
        'sp500_close', 'sp500_return_1d',
        'nasdaq_comp_close', 'nasdaq_comp_return_1d',
        'nifty50_close', 'nifty50_return_1d',
        # Currency / Rates
        'dxy_close', 'dxy_return_1d',
        'us_10y_yield_close', 'us_10y_yield_change',
        # US Sector ETFs
        'xlk_return_1d', 'xlf_return_1d', 'xle_return_1d',
        'xlv_return_1d', 'xli_return_1d', 'xlc_return_1d',
        'xly_return_1d', 'xlp_return_1d', 'xlb_return_1d',
        'xlre_return_1d', 'xlu_return_1d',
        # India Sector Indices
        'nifty_it_return_1d', 'nifty_bank_return_1d',
        'nifty_pharma_return_1d', 'nifty_auto_return_1d',
        'nifty_fmcg_return_1d',
    ]

    placeholders = ', '.join(['?' for _ in db_columns])
    col_names = ', '.join(db_columns)
    insert_sql = f"INSERT INTO {target_table} ({col_names}) VALUES ({placeholders})"

    inserted = 0
    updated = 0
    skipped = 0

    for idx, row in df.iterrows():
        trading_date = idx.date() if hasattr(idx, 'date') else idx

        if trading_date in existing_dates:
            # Row exists - check if we should update NULL columns
            # Build UPDATE statement for non-NULL values we have
            updates = []
            values = []
            
            for col in db_columns[1:]:  # Skip trading_date
                val = row.get(col, None)
                if val is not None and pd.notna(val):
                    updates.append(f"{col} = ?")
                    values.append(float(val))
            
            if updates:
                # Update existing row with new non-NULL values
                update_sql = f"UPDATE {target_table} SET {', '.join(updates)} WHERE trading_date = ?"
                values.append(trading_date)
                try:
                    cursor.execute(update_sql, values)
                    if cursor.rowcount > 0:
                        updated += 1
                        logger.info(f"  Updated {trading_date} with {len(updates)} columns")
                    else:
                        skipped += 1
                except Exception as e:
                    logger.error(f"Error updating {trading_date}: {e}")
            else:
                skipped += 1
        else:
            # New row - insert it
            values = [trading_date]
            for col in db_columns[1:]:  # Skip trading_date
                val = row.get(col, None)
                if val is not None and pd.notna(val):
                    values.append(float(val))
                else:
                    values.append(None)

            try:
                cursor.execute(insert_sql, values)
                inserted += 1
            except Exception as e:
                logger.error(f"Error inserting {trading_date}: {e}")

    conn.commit()
    logger.info(f"Inserted {inserted} new rows, updated {updated} existing rows, skipped {skipped} unchanged")


# ============================================================
# Main
# ============================================================

def main():
    parser = argparse.ArgumentParser(description='Fetch daily market context data')
    parser.add_argument('--backfill', action='store_true',
                        help=f'Backfill {BACKFILL_DAYS} days of historical data')
    args = parser.parse_args()

    logger.info("=" * 60)
    logger.info("Market Context Daily ETL")
    logger.info(f"Date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info(f"Python: {sys.executable} ({sys.version.split()[0]})")
    logger.info("=" * 60)

    conn = connect_db()
    ensure_table(conn)

    if args.backfill:
        start_date = datetime.today() - timedelta(days=BACKFILL_DAYS)
        logger.info(f"Backfill mode: loading {BACKFILL_DAYS} days from {start_date.date()}")
    else:
        last_date = get_last_date(conn)
        if last_date:
            # Convert date to datetime for consistency
            # IMPORTANT: Go back 7 days to ensure we have enough previous data for pct_change()
            # This accounts for weekends, holidays, and data gaps
            start_date = datetime.combine(last_date, datetime.min.time()) - timedelta(days=7)
            logger.info(f"Incremental mode: last date in DB = {last_date}, fetching from {start_date.date()} (7-day lookback for pct_change)")
        else:
            start_date = datetime.today() - timedelta(days=BACKFILL_DAYS)
            logger.info(f"First run: no data found, backfilling {BACKFILL_DAYS} days")

    end_date = datetime.today() + timedelta(days=1)

    if start_date.date() >= end_date.date():
        logger.info("Data is already up to date. Nothing to fetch")
        conn.close()
        return

    df = download_data(start_date, end_date)
    insert_data(conn, df)

    # Summary
    cursor = conn.cursor()
    cursor.execute(f"SELECT COUNT(*), MIN(trading_date), MAX(trading_date) FROM {target_table}")
    count, min_date, max_date = cursor.fetchone()
    logger.info(f"Table summary: {count} rows, {min_date} to {max_date}")

    cursor.close()
    conn.close()
    logger.info("Market context ETL complete!")


if __name__ == '__main__':
    main()
