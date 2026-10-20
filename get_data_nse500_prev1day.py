# This py script run daily using windows task schedular to get previous day data for NSE scripts
import yfinance as yf
import pandas as pd
import pyodbc
import logging
import os
import sys
import smtplib
from email.mime.text import MIMEText
from datetime import datetime, timedelta

# --- Logging setup ---
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
LOG_DIR = os.path.join(SCRIPT_DIR, "logs")
os.makedirs(LOG_DIR, exist_ok=True)
LOG_FILE = os.path.join(LOG_DIR, "nse_stock_fetch.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger(__name__)

# SQL Server Connection Details
server = "localhost\\MSSQLSERVER01"
database = "stockdata_db"
source_table = "nse_500"
target_table = "nse_500_hist_data"

# Alert when more than this fraction of tickers fail or return incomplete rows
ALERT_THRESHOLD = 0.05

# Email configuration (same env vars as get_fundamental_data.py)
EMAIL_SENDER = os.environ.get('STOCK_EMAIL_SENDER', 'sree.amiri@gmail.com')
EMAIL_PASSWORD = os.environ.get('STOCK_EMAIL_PASSWORD', '')
EMAIL_RECIPIENT = os.environ.get('STOCK_EMAIL_RECIPIENT', 'sree.amiri@gmail.com')
SMTP_SERVER = os.environ.get('STOCK_SMTP_SERVER', 'smtp.gmail.com')
SMTP_PORT = int(os.environ.get('STOCK_SMTP_PORT', '587'))


def send_failure_email(subject, body):
    """Send email notification when the fetch has too many failures."""
    if not all([EMAIL_SENDER, EMAIL_PASSWORD, EMAIL_RECIPIENT]):
        logger.warning("Email not configured. Set STOCK_EMAIL_SENDER, STOCK_EMAIL_PASSWORD, STOCK_EMAIL_RECIPIENT env vars.")
        logger.warning("Would have sent email — Subject: %s", subject)
        return
    try:
        msg = MIMEText(body, 'plain')
        msg['From'] = EMAIL_SENDER
        msg['To'] = EMAIL_RECIPIENT
        msg['Subject'] = subject
        with smtplib.SMTP(SMTP_SERVER, SMTP_PORT) as server:
            server.starttls()
            server.login(EMAIL_SENDER, EMAIL_PASSWORD)
            server.send_message(msg)
        logger.info("Failure notification email sent to %s", EMAIL_RECIPIENT)
    except Exception as e:
        logger.error("Failed to send email notification: %s", e)


logger.info("=" * 50)
logger.info("NSE Stock Fetch started at %s", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
logger.info("Python: %s", sys.executable)
logger.info("=" * 50)

# Connect to SQL Server
try:
    conn = pyodbc.connect(
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={server};"
        f"DATABASE={database};"
        f"Trusted_Connection=yes;"
    )
    cursor = conn.cursor()
    logger.info("Connected to SQL Server successfully.")
except Exception as e:
    logger.error("Connection failed: %s", e, exc_info=True)
    sys.exit(1)

# Create the target table if not exists
create_table_query = f"""
IF NOT EXISTS (SELECT * FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = '{target_table}')
BEGIN
    CREATE TABLE {target_table} (
        trading_date DATE,
        open_price VARCHAR(50),
        high_price VARCHAR(50),
        low_price VARCHAR(50),
        close_price VARCHAR(50),
        volume VARCHAR(50),
        dividend VARCHAR(50),
        stocksplit VARCHAR(50),
        ticker VARCHAR(50),
        company VARCHAR(255)
    );
END
"""
cursor.execute(create_table_query)
conn.commit()

# Fetch NSE-500 tickers from source table
cursor.execute(f"SELECT ticker, company_name FROM {source_table}")
nse500_tickers = cursor.fetchall()

if not nse500_tickers:
    logger.error("No tickers found in source table.")
    sys.exit(1)

logger.info("Found %d tickers to process.", len(nse500_tickers))

success_count = 0
skip_count = 0
error_count = 0
incomplete_count = 0
failed_tickers = []

# Loop through each ticker
for ticker, company_name in nse500_tickers:
    try:
        # Get the latest date already available for the ticker
        cursor.execute(f"SELECT MAX(trading_date) FROM {target_table} WHERE ticker = ?", ticker)
        max_date = cursor.fetchone()[0]

        # If no data exists, fetch for past year
        if max_date:
            start_date = max_date + timedelta(days=1)
        else:
            start_date = datetime.today() - timedelta(days=365)

        end_date = datetime.today() + timedelta(days=1)

        logger.info("Fetching data for %s from %s to %s", ticker, start_date.strftime('%Y-%m-%d'), end_date.strftime('%Y-%m-%d'))

        stock = yf.Ticker(ticker)
        data = stock.history(start=start_date.strftime('%Y-%m-%d'), end=end_date.strftime('%Y-%m-%d'), interval="1d")

        if data.empty:
            logger.warning("No data found for %s. Skipping...", ticker)
            skip_count += 1
            continue

        data = data.reset_index().rename(columns={"Date": "trading_date"})
        data["Ticker"] = ticker
        data["Company"] = company_name

        # Yahoo sometimes returns incomplete bars with NaN prices. Keep only rows before the
        # first incomplete one, so MAX(trading_date) stays behind it and the next run retries it.
        bad_mask = data[["Open", "High", "Low", "Close"]].isna().any(axis=1)
        if bad_mask.any():
            first_bad = bad_mask.values.argmax()
            bad_dates = ", ".join(str(d)[:10] for d in data.loc[bad_mask, "trading_date"])
            logger.warning("%s: incomplete price data for %s; loading %d row(s) before it, will retry next run",
                           ticker, bad_dates, first_bad)
            data = data.iloc[:first_bad]
            incomplete_count += 1
            if data.empty:
                continue

        inserted = 0
        skipped = 0
        for _, row in data.iterrows():
            trade_date = row['trading_date']
            # Strip timezone if present (yfinance returns tz-aware dates)
            if hasattr(trade_date, 'tz') and trade_date.tz is not None:
                trade_date = trade_date.tz_localize(None)

            # Check if record already exists for this ticker + date
            cursor.execute(
                f"SELECT COUNT(*) FROM {target_table} WHERE ticker = ? AND trading_date = ?",
                ticker, trade_date
            )
            if cursor.fetchone()[0] > 0:
                skipped += 1
                continue

            insert_query = f"""
            INSERT INTO {target_table} (
                trading_date, open_price, high_price, low_price, close_price,
                volume, dividend, stocksplit, ticker, company
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
            cursor.execute(insert_query,
                           trade_date, row['Open'], row['High'], row['Low'], row['Close'],
                           row['Volume'], row['Dividends'], row['Stock Splits'], row['Ticker'], row['Company'])
            inserted += 1

        conn.commit()
        if skipped > 0:
            logger.info("Processed %s: %d inserted, %d skipped (already exist)", ticker, inserted, skipped)
        else:
            logger.info("Inserted data for %s (%d rows)", ticker, inserted)
        success_count += 1

    except Exception as e:
        # Discard this ticker's uncommitted inserts so the next ticker's commit doesn't save a partial load
        conn.rollback()
        logger.error("Failed to process %s: %s", ticker, e, exc_info=True)
        error_count += 1
        failed_tickers.append(ticker)
        continue

# Cleanup
cursor.close()
conn.close()
logger.info("=" * 50)
logger.info("NSE-500 fetch complete. Success: %d | Skipped: %d | Incomplete: %d | Errors: %d",
            success_count, skip_count, incomplete_count, error_count)
logger.info("=" * 50)

problem_count = error_count + incomplete_count
if problem_count > ALERT_THRESHOLD * len(nse500_tickers):
    summary = (f"NSE-500 daily fetch on {datetime.now():%Y-%m-%d %H:%M} had problems for "
               f"{problem_count} of {len(nse500_tickers)} tickers.\n\n"
               f"Success: {success_count}\nSkipped (no data): {skip_count}\n"
               f"Incomplete (NaN prices from Yahoo, will retry): {incomplete_count}\nErrors: {error_count}\n\n"
               f"Failed tickers (first 50): {', '.join(failed_tickers[:50])}\n\n"
               f"Downstream NSE indicators/predictions may be running on stale data. See {LOG_FILE}")
    logger.error(summary)
    send_failure_email(f"NSE-500 data fetch problem: {problem_count}/{len(nse500_tickers)} tickers", summary)
    sys.exit(1)
