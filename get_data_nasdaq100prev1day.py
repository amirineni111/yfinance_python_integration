# this py scripts runs from windows task schedular on daily to get previous days data for Nasdaq 
import yfinance as yf
import pandas as pd
import pyodbc
import logging
import os
import sys
import smtplib
from email.mime.text import MIMEText
from datetime import datetime, timedelta

# Logging setup
log_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'logs')
os.makedirs(log_dir, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s',
    handlers=[
        logging.FileHandler(os.path.join(log_dir, 'nasdaq_stock_fetch.log')),
        logging.StreamHandler()
    ]
)

# SQL Server connection setup
server = "localhost\\MSSQLSERVER01"
database = "stockdata_db"
source_table = "nasdaq_top100"
target_table = "nasdaq_100_hist_data"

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
        logging.warning("Email not configured. Set STOCK_EMAIL_SENDER, STOCK_EMAIL_PASSWORD, STOCK_EMAIL_RECIPIENT env vars.")
        logging.warning(f"Would have sent email — Subject: {subject}")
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
        logging.info(f"Failure notification email sent to {EMAIL_RECIPIENT}")
    except Exception as e:
        logging.error(f"Failed to send email notification: {e}")


# Connect to SQL Server
try:
    conn = pyodbc.connect(
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={server};"
        f"DATABASE={database};"
        f"Trusted_Connection=yes;"
    )
    cursor = conn.cursor()
    print("✅ Connected to SQL Server.")
except Exception as e:
    print("❌ Failed to connect to SQL Server:", e)
    exit()

# Create table if not exists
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

# Fetch NASDAQ-100 tickers
cursor.execute(f"SELECT ticker, company_name FROM {source_table}")
nasdaq100_tickers = cursor.fetchall()

if not nasdaq100_tickers:
    print("❌ No tickers found.")
    exit()

error_count = 0
incomplete_count = 0
failed_tickers = []

# Loop through tickers
for ticker, company_name in nasdaq100_tickers:
    try:
        cursor.execute(f"SELECT MAX(trading_date) FROM {target_table} WHERE ticker = ?", ticker)
        max_date = cursor.fetchone()[0]

        # Determine start date
        if max_date:
            start_date = max_date + timedelta(days=1)
        else:
            start_date = datetime.today() - timedelta(days=365)

        end_date = datetime.today() + timedelta(days=1)

        logging.info(f"{ticker}: Fetching from {start_date} to {end_date}...")


        stock = yf.Ticker(ticker)
        data = stock.history(start=start_date.strftime('%Y-%m-%d'), end=end_date.strftime('%Y-%m-%d'), interval="1d")

        if data.empty:
            logging.warning(f"{ticker}: No data returned. Skipping.")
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
            logging.warning(f"{ticker}: incomplete price data for {bad_dates}; loading {first_bad} row(s) before it, will retry next run")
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
            INSERT INTO {target_table} (trading_date, open_price, high_price, low_price, close_price, volume, dividend, stocksplit, ticker, company)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """
            stock_splits = row.get('Stock Splits', row.get('Capital Gains', 0))
            cursor.execute(insert_query, trade_date, row['Open'], row['High'], row['Low'], row['Close'],
                           row['Volume'], row['Dividends'], stock_splits, row['Ticker'], row['Company'])
            inserted += 1

        conn.commit()
        if skipped > 0:
            logging.info(f"{ticker}: {inserted} inserted, {skipped} skipped (already exist)")
        else:
            logging.info(f"{ticker}: {inserted} rows inserted.")

    except Exception as e:
        # Discard this ticker's uncommitted inserts so the next ticker's commit doesn't save a partial load
        conn.rollback()
        logging.error(f"{ticker}: FAILED — {e}")
        error_count += 1
        failed_tickers.append(ticker)
        continue

# Clean up
cursor.close()
conn.close()
logging.info(f"All done! Incomplete: {incomplete_count} | Errors: {error_count}")

problem_count = error_count + incomplete_count
if problem_count > ALERT_THRESHOLD * len(nasdaq100_tickers):
    summary = (f"NASDAQ-100 daily fetch on {datetime.now():%Y-%m-%d %H:%M} had problems for "
               f"{problem_count} of {len(nasdaq100_tickers)} tickers.\n\n"
               f"Incomplete (NaN prices from Yahoo, will retry): {incomplete_count}\nErrors: {error_count}\n\n"
               f"Failed tickers: {', '.join(failed_tickers)}\n\n"
               f"Downstream NASDAQ indicators/predictions may be running on stale data. See logs/nasdaq_stock_fetch.log")
    logging.error(summary)
    send_failure_email(f"NASDAQ-100 data fetch problem: {problem_count}/{len(nasdaq100_tickers)} tickers", summary)
    sys.exit(1)