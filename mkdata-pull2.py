#!/usr/bin/env python3
"""Save SMH and SPY daily prices for the smh-vs-spy-2027-06 hypothesis.

    pip install yfinance
    python3 pull_smh_spy.py            # run inside a checkout of daily-news-data-1, branch mkdata

Writes market-data/pb-2027.1/<today>/SMH.csv, SPY.csv and manifest.json. Existing pulls are never touched.
Run it once now (starting value) and once on 1 July 2027, after the 30 June close (end value).
"""
import csv, hashlib, json, sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

FIELDS = {"open": "Open", "high": "High", "low": "Low", "close": "Close", "adj_close": "Adj Close",
          "volume": "Volume", "dividends": "Dividends", "splits": "Stock Splits"}


def main(root="market-data"):
    import yfinance as yf

    now = datetime.now(timezone.utc)
    out = Path(root) / "pb-2027.1" / now.strftime("%Y-%m-%dT%H%MZ")
    out.mkdir(parents=True)
    files = []
    for sym in ("SMH", "SPY"):
        df = yf.Ticker(sym).history(start="2026-12-01", end=str(date.today() + timedelta(days=1)),
                                    interval="1d", auto_adjust=False, actions=True)
        days = [str(d)[:10] for d in df.index]
        if "2026-12-18" not in days:
            sys.exit(f"{sym}: no row for 2026-12-18, nothing to commit")
        path = out / f"{sym}.csv"
        with path.open("w", newline="") as fh:
            w = csv.writer(fh, lineterminator="\n")
            w.writerow(["date", "ticker", *FIELDS])
            for day, (_, row) in zip(days, df.iterrows()):
                w.writerow([day, sym, *(repr(round(float(row[c]), 6)) for c in FIELDS.values())])
        files.append({"symbol": sym, "file": path.name, "first": days[0], "last": days[-1], "rows": len(days),
                      "sha256": hashlib.sha256(path.read_bytes()).hexdigest()})
        print(sym, "close on 2026-12-18:", round(float(df["Close"].iloc[days.index("2026-12-18")]), 4))
    manifest = {"source": "Yahoo Finance through yfinance " + str(getattr(yf, "__version__", "?")),
                "fetched_at": now.isoformat(timespec="seconds"),
                "price_basis": "close is split-adjusted; adj_close is split- and dividend-adjusted", "files": files}
    (out / "manifest.json").write_text(json.dumps(manifest, indent=1) + "\n")
    print("Written to", out)


if __name__ == "__main__":
    main(*sys.argv[1:2])

