#!/usr/bin/env python3
"""Pull the daily market data the news simulation needs from Yahoo Finance.

    pip install yfinance
    python3 pull_yahoo_prices.py

Writes market-data/yahoo/daily/<SYMBOL>.csv (one file per symbol) and market-data/yahoo/manifest.json.
Commit the whole market-data folder. Run it again any time: every file is rewritten from Yahoo.
"""
import csv, hashlib, json, sys, time
from datetime import datetime, timezone
from pathlib import Path

# ---- dates (first day wanted; Yahoo starts later if the symbol was listed later) ----
END = "2026-12-23"          # first day NOT included, so the last session is 22 Dec 2026
STOCK_START = "2024-06-01"  # news starts 12 Dec 2025; the extra 18 months warm up volatility and momentum
FUND_START = "1998-01-01"   # long history for the price-only strategies
BTC_START = "2014-09-17"    # first day Yahoo has

# ---- symbols ----
STOCKS = """
AAPL ABBV ABT ACN ADBE AMAT AMD AMGN AMT AMZN AVGO AXP BA BAC BK BKNG BLK BMY BRK-B C CAT CL CMCSA COF COP COST
CRM CSCO CVS CVX DE DHR DIS DUK EMR FDX GD GE GEV GILD GM GOOGL GS HD HON IBM INTC INTU ISRG JNJ JPM KO LIN LLY
LMT LOW LRCX MA MCD MDLZ MDT MET META MMM MO MRK MS MSFT MU NEE NFLX NKE NOW NVDA ORCL PEP PFE PG PLTR PM PYPL
QCOM RTX SBUX SCHW SO SPG T TGT TMO TMUS TSLA TXN UBER UNH UNP UPS USB V VZ WFC WMT XOM
""".split()                                                             # 103 large US companies
SECTORS = "XLB XLC XLE XLF XLI XLK XLP XLRE XLU XLV XLY".split()        # US sector funds
MARKET = "SPY QQQ DIA IWM TLT IEF LQD HYG GLD IAU USO UUP".split()      # stock, bond, gold, oil and dollar funds
INDEX = ["^VIX", "^TNX", "BZ=F", "CL=F"]                                # volatility, 10-year yield, Brent, WTI
PULL = ([(s, STOCK_START) for s in STOCKS] + [(s, FUND_START) for s in SECTORS + MARKET + INDEX]
        + [("BTC-USD", BTC_START)])

FIELDS = {"open": "Open", "high": "High", "low": "Low", "close": "Close", "adj_close": "Adj Close",
          "volume": "Volume", "dividends": "Dividends", "splits": "Stock Splits"}


def num(v):
    v = float(v)
    return "" if v != v else f"{v:.7g}"


def main(root="market-data"):
    import yfinance as yf

    out = Path(root) / "yahoo"
    (out / "daily").mkdir(parents=True, exist_ok=True)
    files, failed = [], []
    for i, (sym, start) in enumerate(PULL, 1):
        df = None
        for wait in (0, 5, 20):  # three tries, then report the symbol and go on
            time.sleep(wait)
            try:
                df = yf.Ticker(sym).history(start=start, end=END, interval="1d", auto_adjust=False, actions=True)
            except Exception as exc:
                print(f"  {sym}: {exc}", file=sys.stderr)
                df = None
            if df is not None and len(df):
                break
        if df is None or not len(df):
            failed.append(sym)
            continue
        path = out / "daily" / (sym.replace("^", "_").replace("=", "_") + ".csv")
        with path.open("w", newline="") as fh:
            w = csv.writer(fh, lineterminator="\n")
            w.writerow(["date", "ticker", *FIELDS])
            for day, row in df.iterrows():
                w.writerow([str(day)[:10], sym, *(num(row[c]) if c in df.columns else "" for c in FIELDS.values())])
        first, last = str(df.index[0])[:10], str(df.index[-1])[:10]
        files.append({"symbol": sym, "file": f"daily/{path.name}", "first": first, "last": last, "rows": len(df),
                      "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
        print(f"{i:3d}/{len(PULL)} {sym:8s} {first} to {last}", flush=True)
        time.sleep(0.3)
    manifest = {"source": "Yahoo Finance through yfinance " + str(getattr(yf, "__version__", "?")),
                "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "end_exclusive": END,
                "price_basis": "close is split-adjusted; adj_close is split- and dividend-adjusted",
                "missing": failed, "files": files}
    (out / "manifest.json").write_text(json.dumps(manifest, indent=1) + "\n")
    print(f"\n{len(files)} of {len(PULL)} symbols written to {out}/")
    print("Missing: " + (", ".join(failed) or "none"))


if __name__ == "__main__":
    main(*sys.argv[1:2])

