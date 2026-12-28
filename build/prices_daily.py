"""Build lake/prices_daily.parquet and lake/catalog/prices_daily.json."""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

PRICES_ROOT = Path(
    os.environ.get("RFA_SIM_RUNS", Path.home() / "projects" / "rfa-sim-runs")
) / "prices"
REPO_ROOT = Path(__file__).resolve().parent.parent
OUT_PARQUET = REPO_ROOT / "lake" / "prices_daily.parquet"
OUT_CATALOG = REPO_ROOT / "lake" / "catalog" / "prices_daily.json"

YAHOO_URL = "https://finance.yahoo.com"
YAHOO_LICENSE = "Yahoo Finance terms: personal use, no redistribution"

COLUMN_SPECS = [
    {"name": "date", "type": "date32", "description": "Trading date (YYYY-MM-DD, timezone-naive)."},
    {"name": "symbol", "type": "string", "description": "Ticker symbol from manifest."},
    {"name": "open", "type": "float64", "description": "Opening price."},
    {"name": "high", "type": "float64", "description": "Intraday high price."},
    {"name": "low", "type": "float64", "description": "Intraday low price."},
    {"name": "close", "type": "float64", "description": "Closing price."},
    {"name": "adj_close", "type": "float64", "description": "Adjusted closing price."},
    {"name": "volume", "type": "Int64", "description": "Trading volume."},
    {"name": "dividends", "type": "float64", "description": "Dividend payout on the date."},
    {"name": "splits", "type": "float64", "description": "Stock split ratio on the date."},
    {"name": "pull_id", "type": "string", "description": "Source pull folder name."},
    {"name": "fetched_at", "type": "timestamp[us, tz=UTC]", "description": "UTC timestamp when the pull was fetched."},
]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    frames: list[pd.DataFrame] = []
    sources: list[dict[str, str]] = []

    folders = sorted(p for p in PRICES_ROOT.iterdir() if p.is_dir())
    for folder in folders:
        manifest_path = folder / "manifest.json"
        if not manifest_path.exists():
            continue

        manifest_sha = sha256_file(manifest_path)
        with manifest_path.open("r", encoding="utf-8") as f:
            manifest = json.load(f)

        pull_id = folder.name
        fetched_at_raw = manifest["fetched_at"]
        fetched_at_ts = pd.Timestamp(fetched_at_raw)
        if fetched_at_ts.tzinfo is None:
            fetched_at_ts = fetched_at_ts.tz_localize("UTC")
        else:
            fetched_at_ts = fetched_at_ts.tz_convert("UTC")

        sources.append(
            {
                "name": manifest.get("source", pull_id),
                "url": YAHOO_URL,
                "fetched_at": fetched_at_raw,
                "sha256": manifest_sha,
                "license": YAHOO_LICENSE,
            }
        )

        for entry in manifest.get("files", []):
            csv_path = folder / entry["file"]
            df = pd.read_csv(csv_path)
            out = pd.DataFrame(
                {
                    "date": pd.to_datetime(df["date"]).dt.date,
                    "symbol": str(entry["symbol"]),
                    "open": pd.to_numeric(df["open"], errors="coerce").astype("float64"),
                    "high": pd.to_numeric(df["high"], errors="coerce").astype("float64"),
                    "low": pd.to_numeric(df["low"], errors="coerce").astype("float64"),
                    "close": pd.to_numeric(df["close"], errors="coerce").astype("float64"),
                    "adj_close": pd.to_numeric(df["adj_close"], errors="coerce").astype("float64"),
                    "volume": pd.to_numeric(df["volume"], errors="coerce").astype("Int64"),
                    "dividends": pd.to_numeric(df["dividends"], errors="coerce").astype("float64"),
                    "splits": pd.to_numeric(df["splits"], errors="coerce").astype("float64"),
                    "pull_id": pull_id,
                    "fetched_at": fetched_at_ts,
                }
            )
            frames.append(out)

    if frames:
        combined = pd.concat(frames, ignore_index=True)
        combined = combined.dropna(subset=["close"])
        combined = combined.sort_values("fetched_at", kind="mergesort")
        combined = combined.drop_duplicates(subset=["date", "symbol"], keep="last")
        combined = combined.sort_values(["date", "symbol"], kind="mergesort").reset_index(drop=True)
    else:
        combined = pd.DataFrame(
            {
                "date": pd.Series(dtype="object"),
                "symbol": pd.Series(dtype="string"),
                "open": pd.Series(dtype="float64"),
                "high": pd.Series(dtype="float64"),
                "low": pd.Series(dtype="float64"),
                "close": pd.Series(dtype="float64"),
                "adj_close": pd.Series(dtype="float64"),
                "volume": pd.Series(dtype="Int64"),
                "dividends": pd.Series(dtype="float64"),
                "splits": pd.Series(dtype="float64"),
                "pull_id": pd.Series(dtype="string"),
                "fetched_at": pd.Series(dtype="datetime64[ns, UTC]"),
            }
        )

    schema = pa.schema(
        [
            ("date", pa.date32()),
            ("symbol", pa.string()),
            ("open", pa.float64()),
            ("high", pa.float64()),
            ("low", pa.float64()),
            ("close", pa.float64()),
            ("adj_close", pa.float64()),
            ("volume", pa.int64()),
            ("dividends", pa.float64()),
            ("splits", pa.float64()),
            ("pull_id", pa.string()),
            ("fetched_at", pa.timestamp("us", tz="UTC")),
        ]
    )

    OUT_PARQUET.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(combined, schema=schema, preserve_index=False)
    pq.write_table(table, OUT_PARQUET, compression="zstd")

    rows = int(len(combined))
    n_symbols = int(combined["symbol"].nunique()) if rows else 0
    date_min = combined["date"].min().isoformat() if rows else None
    date_max = combined["date"].max().isoformat() if rows else None

    catalog = {
        "table": "prices_daily",
        "description": "Daily OHLCV prices, adjusted close, dividends, and splits from Yahoo Finance pulls.",
        "grain": "One row is one symbol on one trading date.",
        "key": ["date", "symbol"],
        "columns": COLUMN_SPECS,
        "rows": rows,
        "date_min": date_min,
        "date_max": date_max,
        "sources": sources,
        "built_at": datetime.now(timezone.utc).isoformat(),
        "build_script": "build/prices_daily.py",
    }

    OUT_CATALOG.parent.mkdir(parents=True, exist_ok=True)
    with OUT_CATALOG.open("w", encoding="utf-8") as f:
        json.dump(catalog, f, indent=2)
        f.write("\n")

    print(f"rows: {rows}, symbols: {n_symbols}, date range: {date_min} to {date_max}")


if __name__ == "__main__":
    main()
