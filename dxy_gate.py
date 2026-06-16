"""
dxy_gate.py — DXY Direction Gate for Forex ML Pipeline
=======================================================
Fetches or derives USD Index direction, writes a gate decision to
forex_dxy_gate_log, then the view vw_forex_effective_signals applies
it automatically. forex_ml_predictions is never modified.

Usage
-----
  python dxy_gate.py                        # gate for today
  python dxy_gate.py --date 2026-06-09      # backfill a date
  python dxy_gate.py --backfill-days 14     # backfill last 14 days
  python dxy_gate.py --preview              # print gate without saving

Pipeline position
-----------------
  [existing: fetch forex prices + generate predictions]
       ↓
  [THIS SCRIPT: compute DXY direction → write gate_log]
       ↓
  [reporting: query vw_forex_effective_signals instead of forex_ml_predictions]
"""

import argparse
import logging
from datetime import date, timedelta
from typing import Optional, Tuple

import numpy as np
import pandas as pd
import pyodbc
import yfinance as yf

# ── Logging ────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("dxy_gate")

# ── Config ─────────────────────────────────────────────────────────────────────
DB_CONN_STR = (
    "DRIVER={ODBC Driver 17 for SQL Server};"
    "SERVER=localhost\\MSSQLSERVER01;"
    "DATABASE=stockdata_db;"
    "Trusted_Connection=yes;"
)

DXY_TICKER         = "DX-Y.NYB"   # ICE U.S. Dollar Index spot on Yahoo Finance
LOOKBACK_DAYS      = 90            # history to fetch for indicator calculation
CONF_THRESHOLD     = 0.60          # minimum confidence to activate the gate
TREND_GATE_PCT     = 0.30          # minimum 3-day DXY trend to trigger direction

# Pair groups — USD direction logic
# USD-quote: price FALLS when USD strengthens (EURUSD etc.)
USD_QUOTE = {"EURUSD", "GBPUSD", "AUDUSD", "NZDUSD"}
# USD-base:  price RISES when USD strengthens (USDJPY etc.)
USD_BASE  = {"USDJPY", "USDSGD", "USDHKD", "USDINR"}


# ── Database ───────────────────────────────────────────────────────────────────
def get_conn() -> pyodbc.Connection:
    return pyodbc.connect(DB_CONN_STR, autocommit=False)


def gate_date_exists(conn: pyodbc.Connection, gate_date: date) -> bool:
    cur = conn.cursor()
    cur.execute(
        "SELECT 1 FROM dbo.forex_dxy_gate_log WHERE gate_date = ?", gate_date
    )
    return cur.fetchone() is not None


def get_forex_closes(conn: pyodbc.Connection, days: int = LOOKBACK_DAYS) -> pd.DataFrame:
    """Pull pair closes from forex_hist_data — used for synthetic DXY fallback."""
    sql = """
        SELECT symbol, trading_date, CAST(close_price AS FLOAT) AS close_price
        FROM   dbo.forex_hist_data
        WHERE  trading_date >= DATEADD(DAY, ?, GETDATE())
          AND  symbol IN ('EURUSD','GBPUSD','AUDUSD','NZDUSD','USDJPY','USDSGD')
        ORDER  BY trading_date
    """
    df = pd.read_sql(sql, conn, params=[-days])
    if df.empty:
        return pd.DataFrame()
    return (
        df.pivot(index="trading_date", columns="symbol", values="close_price")
        .sort_index()
    )


# ── DXY Data Sources ───────────────────────────────────────────────────────────
def fetch_dxy_yfinance(lookback_days: int = LOOKBACK_DAYS) -> Optional[pd.DataFrame]:
    """
    Primary source: actual DXY from Yahoo Finance.
    Ticker DX-Y.NYB = ICE U.S. Dollar Index.
    Returns a DataFrame indexed by date with columns [open,high,low,close,volume].
    """
    try:
        raw = yf.download(
            DXY_TICKER,
            period=f"{lookback_days}d",
            interval="1d",
            progress=False,
            auto_adjust=True,
        )
        if raw.empty:
            log.warning("yfinance returned empty data for %s", DXY_TICKER)
            return None

        df = raw[["Open", "High", "Low", "Close", "Volume"]].copy()
        df.columns = ["open", "high", "low", "close", "volume"]
        df.index   = pd.to_datetime(df.index).date
        df["is_synthetic"] = False
        df["data_source"]  = "yfinance"
        log.info(
            "Fetched %d DXY bars from yfinance (last: %s, close: %.3f)",
            len(df), df.index[-1], df["close"].iloc[-1],
        )
        return df

    except Exception as exc:
        log.warning("yfinance fetch failed — %s", exc)
        return None


def build_synthetic_dxy(forex_closes: pd.DataFrame) -> Optional[pd.DataFrame]:
    """
    Fallback: derive a DXY direction proxy from the forex pair basket
    already in forex_hist_data. Uses simplified ICE DXY weights.

    Weights (signs inverted for USD-quote pairs):
        EUR/USD  −0.576   (57.6% of DXY, but quoted as EUR per USD → invert)
        USD/JPY  +0.136
        GBP/USD  −0.119
        AUD/USD  −0.060   (approximated)
        NZD/USD  −0.040   (approximated)
        USD/SGD  +0.060   (approximated)

    The result is a synthetic INDEX LEVEL suitable for trend detection,
    not a replication of the 50.14 constant in the official formula.
    """
    weights = {
        "EURUSD": -0.576,
        "USDJPY":  0.136,
        "GBPUSD": -0.119,
        "AUDUSD": -0.060,
        "NZDUSD": -0.040,
        "USDSGD":  0.060,
    }

    available = {p: w for p, w in weights.items() if p in forex_closes.columns}
    if len(available) < 3:
        log.error("Too few pairs available for synthetic DXY (%d)", len(available))
        return None

    returns = forex_closes[list(available.keys())].pct_change().dropna()

    synth_return = sum(w * returns[p] for p, w in available.items())
    synth_level  = (1 + synth_return).cumprod() * 100.0

    df = pd.DataFrame(
        {"open": synth_level, "high": synth_level,
         "low": synth_level,  "close": synth_level, "volume": 0},
        index=synth_return.index,
    )
    df["is_synthetic"] = True
    df["data_source"]  = "pair_basket"
    log.info("Built synthetic DXY proxy — %d rows, last close=%.3f",
             len(df), df["close"].iloc[-1])
    return df


# ── Technical Indicators ───────────────────────────────────────────────────────
def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    """Add RSI-14, MAs, and trend columns inplace."""
    c = df["close"]

    df["daily_return_pct"] = c.pct_change() * 100
    df["ma_5"]             = c.rolling(5).mean()
    df["ma_10"]            = c.rolling(10).mean()
    df["ma_20"]            = c.rolling(20).mean()
    df["trend_3d_pct"]     = c.pct_change(3) * 100
    df["trend_5d_pct"]     = c.pct_change(5) * 100

    # RSI-14 (Wilder smoothing)
    delta = c.diff()
    gain  = delta.clip(lower=0).rolling(14).mean()
    loss  = (-delta.clip(upper=0)).rolling(14).mean()
    rs    = gain / loss.replace(0, np.nan)
    df["rsi_14"] = 100 - (100 / (1 + rs))

    return df


# ── Direction Predictor ────────────────────────────────────────────────────────
def predict_direction(row: pd.Series) -> Tuple[str, float]:
    """
    Rule-based DXY direction scorer.

    Scoring grid (−6 to +6):
      3-day trend  > +0.50%  → +2    < −0.50%  → −2
      3-day trend  > +0.15%  → +1    < −0.15%  → −1
      RSI-14       > 58      → +1    < 42       → −1
      close vs MA10: above  → +1    below      → −1
      5-day trend  > +0.80%  → +1    < −0.80%  → −1

    Direction:   score ≥ +2 → UP | score ≤ −2 → DOWN | else → NEUTRAL
    Confidence:  0.50 + |score| × 0.08  (capped at 0.92)
    """
    score = 0.0

    t3   = float(row.get("trend_3d_pct", 0) or 0)
    t5   = float(row.get("trend_5d_pct", 0) or 0)
    rsi  = float(row.get("rsi_14",       50) or 50)
    cls  = float(row.get("close",        100) or 100)
    ma10 = float(row.get("ma_10",        100) or 100)

    # 3-day trend (primary signal)
    if   t3 >  0.50: score += 2
    elif t3 >  0.15: score += 1
    elif t3 < -0.50: score -= 2
    elif t3 < -0.15: score -= 1

    # RSI
    if   rsi > 58: score += 1
    elif rsi < 42: score -= 1

    # Price vs MA10
    if   ma10 > 0 and cls > ma10: score += 1
    elif ma10 > 0 and cls < ma10: score -= 1

    # 5-day trend (confirmation)
    if   t5 >  0.80: score += 1
    elif t5 < -0.80: score -= 1

    if score >= 2:
        return "UP",      round(min(0.50 + score * 0.08, 0.92), 4)
    elif score <= -2:
        return "DOWN",    round(min(0.50 + abs(score) * 0.08, 0.92), 4)
    else:
        return "NEUTRAL", 0.50


def classify_strength(direction: str, confidence: float) -> str:
    if   direction == "UP"   and confidence >= 0.68: return "STRONG_USD"
    elif direction == "DOWN" and confidence >= 0.68: return "WEAK_USD"
    elif direction == "UP":                          return "MILD_USD_STRENGTH"
    elif direction == "DOWN":                        return "MILD_USD_WEAKNESS"
    else:                                            return "NEUTRAL"


# ── Count suppressed signals ───────────────────────────────────────────────────
def count_suppressed(conn: pyodbc.Connection, gate_date: date,
                     direction: str, confidence: float) -> int:
    """
    Count how many signals in forex_ml_predictions would be suppressed
    by the gate on gate_date (for logging only — no UPDATE).
    """
    if direction == "NEUTRAL" or confidence < CONF_THRESHOLD:
        return 0

    if direction == "UP":
        suppress_signal_quote = "BUY"
        suppress_signal_base  = "SELL"
    else:
        suppress_signal_quote = "SELL"
        suppress_signal_base  = "BUY"

    sql = """
        SELECT COUNT(*)
        FROM   dbo.forex_ml_predictions
        WHERE  CAST(prediction_date AS DATE) = ?
          AND  (
                  (currency_pair IN ('EURUSD','GBPUSD','AUDUSD','NZDUSD')
                   AND predicted_signal = ?)
               OR (currency_pair IN ('USDJPY','USDSGD','USDHKD','USDINR')
                   AND predicted_signal = ?)
              )
    """
    cur = conn.cursor()
    cur.execute(sql, gate_date, suppress_signal_quote, suppress_signal_base)
    return cur.fetchone()[0]


# ── Database Writers ───────────────────────────────────────────────────────────
def upsert_dxy_daily(conn: pyodbc.Connection, df: pd.DataFrame) -> None:
    """Write DXY price + indicator rows into forex_dxy_daily (upsert)."""
    sql_check  = "SELECT 1 FROM dbo.forex_dxy_daily WHERE trading_date = ?"
    sql_insert = """
        INSERT INTO dbo.forex_dxy_daily
            (trading_date, close_price, open_price, high_price, low_price, volume,
             daily_return_pct, ma_5, ma_10, ma_20, rsi_14,
             trend_3d_pct, trend_5d_pct, is_synthetic, data_source)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """
    sql_update = """
        UPDATE dbo.forex_dxy_daily
        SET    close_price=?, open_price=?, high_price=?, low_price=?, volume=?,
               daily_return_pct=?, ma_5=?, ma_10=?, ma_20=?, rsi_14=?,
               trend_3d_pct=?, trend_5d_pct=?, is_synthetic=?, data_source=?,
               last_updated=SYSUTCDATETIME()
        WHERE  trading_date=?
    """

    def _v(row, col):
        val = row.get(col)
        if val is None:
            return None
        try:
            f = float(val)
            return None if np.isnan(f) else round(f, 5)
        except (TypeError, ValueError):
            return None

    cur = conn.cursor()
    n = 0
    for dt, row in df.iterrows():
        vals = (
            _v(row,"close"), _v(row,"open"), _v(row,"high"), _v(row,"low"),
            int(row.get("volume", 0) or 0),
            _v(row,"daily_return_pct"), _v(row,"ma_5"), _v(row,"ma_10"),
            _v(row,"ma_20"), _v(row,"rsi_14"),
            _v(row,"trend_3d_pct"), _v(row,"trend_5d_pct"),
            1 if row.get("is_synthetic") else 0,
            str(row.get("data_source","unknown")),
        )
        cur.execute(sql_check, dt)
        if cur.fetchone():
            cur.execute(sql_update, *vals, dt)
        else:
            cur.execute(sql_insert, dt, *vals)
        n += 1

    conn.commit()
    log.info("Upserted %d rows into forex_dxy_daily", n)


def write_gate_log(
    conn: pyodbc.Connection,
    gate_date: date,
    dxy_row: pd.Series,
    direction: str,
    confidence: float,
    usd_class: str,
    suppressed: int,
) -> None:
    """Write (or overwrite) today's gate decision into forex_dxy_gate_log."""

    sql_del = "DELETE FROM dbo.forex_dxy_gate_log WHERE gate_date = ?"
    sql_ins = """
        INSERT INTO dbo.forex_dxy_gate_log
            (gate_date, dxy_close, dxy_3d_trend_pct, dxy_5d_trend_pct,
             dxy_direction, dxy_confidence, confidence_threshold,
             usd_strength_class, gate_active, signals_suppressed, notes)
        VALUES (?,?,?,?,?,?,?,?,1,?,?)
    """

    notes = (
        f"3d={float(dxy_row.get('trend_3d_pct',0) or 0):.3f}%  "
        f"5d={float(dxy_row.get('trend_5d_pct',0) or 0):.3f}%  "
        f"RSI={float(dxy_row.get('rsi_14',50) or 50):.1f}  "
        f"src={'synthetic' if dxy_row.get('is_synthetic') else 'yfinance'}"
    )

    cur = conn.cursor()
    cur.execute(sql_del, gate_date)
    cur.execute(
        sql_ins,
        gate_date,
        round(float(dxy_row.get("close", 0) or 0), 5),
        round(float(dxy_row.get("trend_3d_pct", 0) or 0), 5),
        round(float(dxy_row.get("trend_5d_pct", 0) or 0), 5),
        direction, confidence, CONF_THRESHOLD,
        usd_class, suppressed, notes,
    )
    conn.commit()
    log.info(
        "Gate log written: %s | %s (conf=%.0f%%) | suppressed=%d | %s",
        gate_date, direction, confidence * 100, suppressed, usd_class,
    )


# ── Post-processing stored procedure ─────────────────────────────────────────────
def refresh_pair_blacklist(conn: pyodbc.Connection) -> None:
    """Run sp_refresh_pair_blacklist to repopulate the pair blacklist table."""
    try:
        cur = conn.cursor()
        cur.execute("EXEC dbo.sp_refresh_pair_blacklist")
        # Drain any result sets so the proc runs to completion.
        while cur.nextset():
            pass
        conn.commit()
        log.info("Executed sp_refresh_pair_blacklist — pair blacklist refreshed.")
    except Exception as exc:
        conn.rollback()
        log.error("sp_refresh_pair_blacklist failed — %s", exc)
        raise


# ── Single-date pipeline ───────────────────────────────────────────────────────
def run_gate_for_date(
    target_date: date,
    dxy_df: pd.DataFrame,
    conn: pyodbc.Connection,
    preview: bool = False,
) -> dict:
    """
    Apply the gate for one specific date using pre-fetched DXY data.
    Returns a summary dict.
    """
    dxy_df.index = pd.to_datetime(dxy_df.index).date

    # Find the DXY row for target_date (or closest prior trading day)
    available = sorted(d for d in dxy_df.index if d <= target_date)
    if not available:
        log.warning("No DXY data on or before %s — skipping", target_date)
        return {}

    row = dxy_df.loc[max(available)]
    direction, confidence = predict_direction(row)
    usd_class = classify_strength(direction, confidence)

    # Count what the gate would suppress
    suppressed = 0 if preview else count_suppressed(conn, target_date, direction, confidence)

    result = {
        "date":        target_date,
        "direction":   direction,
        "confidence":  confidence,
        "usd_class":   usd_class,
        "suppressed":  suppressed,
        "trend_3d":    float(row.get("trend_3d_pct", 0) or 0),
        "rsi":         float(row.get("rsi_14", 50) or 50),
    }

    if preview:
        _print_preview(result, conn, target_date)
        return result

    write_gate_log(conn, target_date, row, direction, confidence, usd_class, suppressed)
    return result


def _print_preview(result: dict, conn: pyodbc.Connection, gate_date: date) -> None:
    """Print a dry-run preview of what the gate would suppress."""
    direction  = result["direction"]
    confidence = result["confidence"]

    print(f"\n{'─'*58}")
    print(f"  DXY Gate Preview — {gate_date}")
    print(f"{'─'*58}")
    print(f"  Direction   : {direction}")
    print(f"  Confidence  : {confidence:.1%}")
    print(f"  3-day trend : {result['trend_3d']:+.3f}%")
    print(f"  RSI-14      : {result['rsi']:.1f}")
    print(f"  USD class   : {result['usd_class']}")

    if direction == "NEUTRAL" or confidence < CONF_THRESHOLD:
        print(f"\n  Gate INACTIVE (confidence {confidence:.1%} < threshold {CONF_THRESHOLD:.0%})")
        return

    if direction == "UP":
        q_signal, b_signal = "BUY", "SELL"
    else:
        q_signal, b_signal = "SELL", "BUY"

    sql = """
        SELECT currency_pair, predicted_signal,
               CAST(signal_confidence AS FLOAT) AS conf
        FROM   dbo.forex_ml_predictions
        WHERE  CAST(prediction_date AS DATE) = ?
          AND  (
                  (currency_pair IN ('EURUSD','GBPUSD','AUDUSD','NZDUSD')
                   AND predicted_signal = ?)
               OR (currency_pair IN ('USDJPY','USDSGD','USDHKD','USDINR')
                   AND predicted_signal = ?)
              )
        ORDER  BY currency_pair
    """
    cur = conn.cursor()
    cur.execute(sql, gate_date, q_signal, b_signal)
    rows = cur.fetchall()

    if rows:
        print(f"\n  Would suppress ({len(rows)} signal(s)):")
        for r in rows:
            print(f"    {r[0]:10s}  {r[1]:5s}  conf={r[2]:.0%}  → HOLD")
    else:
        print(f"\n  No conflicting signals found for {gate_date}")
    print(f"{'─'*58}\n")


# ── Main Entry Point ───────────────────────────────────────────────────────────
def main() -> None:
    parser = argparse.ArgumentParser(description="DXY Gate — Forex ML Pipeline")
    parser.add_argument("--date",          type=str, help="Target date YYYY-MM-DD (default: today)")
    parser.add_argument("--backfill-days", type=int, default=0,
                        help="Backfill N trading days (e.g. 14)")
    parser.add_argument("--preview",       action="store_true",
                        help="Print preview without writing to database")
    args = parser.parse_args()

    # Resolve target dates
    if args.backfill_days > 0:
        today  = date.today()
        dates  = [today - timedelta(days=i) for i in range(args.backfill_days)]
        dates  = sorted(set(d for d in dates if d.weekday() < 5))  # weekdays only
    else:
        target = date.fromisoformat(args.date) if args.date else date.today()
        dates  = [target]

    # Fetch DXY data once
    dxy_df = fetch_dxy_yfinance(LOOKBACK_DAYS)
    with get_conn() as conn:
        if dxy_df is None:
            log.info("Falling back to synthetic DXY from forex_hist_data")
            closes = get_forex_closes(conn)
            dxy_df = build_synthetic_dxy(closes)
        if dxy_df is None:
            log.error("Cannot compute DXY — no data available")
            return

        # Add indicators once for the full history
        dxy_df = add_indicators(dxy_df)

        # Write history to DB
        if not args.preview:
            upsert_dxy_daily(conn, dxy_df)

        # Apply gate per date
        print(f"\n{'='*58}")
        print("  DXY Gate Results")
        print(f"{'='*58}")
        for d in dates:
            result = run_gate_for_date(d, dxy_df.copy(), conn, preview=args.preview)
            if result and not args.preview:
                print(
                    f"  {result['date']}  {result['direction']:8s}"
                    f"  conf={result['confidence']:.0%}"
                    f"  suppressed={result['suppressed']}"
                    f"  [{result['usd_class']}]"
                )
        print(f"{'='*58}\n")

        # Post-processing: refresh the pair blacklist table in SQL Server.
        if not args.preview:
            refresh_pair_blacklist(conn)

    log.info("Done — query vw_forex_effective_signals for gated signals.")


if __name__ == "__main__":
    main()
