"""Build lake/gdelt_tone_daily.parquet and lake/catalog/gdelt_tone_daily.json."""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

INPUT_CSV = Path(
    os.environ.get("RFA_SIM_RUNS", Path.home() / "projects" / "rfa-sim-runs")
) / "gdelt-tone" / "2026-12-24T1615Z" / "daily_panel.csv"
REPO_ROOT = Path(__file__).resolve().parent.parent
OUT_PARQUET = REPO_ROOT / "lake" / "gdelt_tone_daily.parquet"
OUT_CATALOG = REPO_ROOT / "lake" / "catalog" / "gdelt_tone_daily.json"

GDELT_URL = "https://api.gdeltproject.org/api/v2/doc/doc"
GDELT_LICENSE = "GDELT: free and open, cite the GDELT Project"
FETCHED_AT = "2026-12-24T16:15:00Z"

COLUMN_SPECS = [
    {"name": "date", "type": "date32", "description": "Observation date (YYYY-MM-DD, timezone-naive)."},
    {"name": "country", "type": "string", "description": "Two-letter source country code."},
    {"name": "tone", "type": "float64", "description": "Average GDELT DOC tone of matching articles."},
    {"name": "article_count", "type": "Int64", "description": "Number of matching articles for the country and date."},
    {"name": "all_articles", "type": "Int64", "description": "Total articles GDELT monitored that day, from the norm series."},
]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    panel = pd.read_csv(INPUT_CSV, header=[0, 1], index_col=0)

    # The first column level is country; the second contains tone/count/norm.
    long = panel.stack(level=0).rename_axis(index=["date", "country"])
    combined = long.reset_index()
    combined = combined.rename(
        columns={"tone": "tone", "count": "article_count", "norm": "all_articles"}
    )

    combined["date"] = pd.to_datetime(combined["date"]).dt.date
    combined["country"] = combined["country"].astype("string")
    combined["tone"] = pd.to_numeric(combined["tone"], errors="coerce").astype("float64")
    combined["article_count"] = pd.to_numeric(
        combined["article_count"], errors="coerce"
    ).astype("Int64")
    combined["all_articles"] = pd.to_numeric(
        combined["all_articles"], errors="coerce"
    ).astype("Int64")

    # Retain missing tone observations unless all three measures are missing.
    combined = combined.dropna(
        subset=["tone", "article_count", "all_articles"], how="all"
    )
    combined = combined[
        ["date", "country", "tone", "article_count", "all_articles"]
    ]
    combined = combined.sort_values(
        ["date", "country"], kind="mergesort"
    ).reset_index(drop=True)

    schema = pa.schema(
        [
            ("date", pa.date32()),
            ("country", pa.string()),
            ("tone", pa.float64()),
            ("article_count", pa.int64()),
            ("all_articles", pa.int64()),
        ]
    )

    OUT_PARQUET.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(combined, schema=schema, preserve_index=False)
    pq.write_table(table, OUT_PARQUET, compression="zstd")

    rows = int(len(combined))
    n_countries = int(combined["country"].nunique()) if rows else 0
    date_min = combined["date"].min().isoformat() if rows else None
    date_max = combined["date"].max().isoformat() if rows else None

    catalog = {
        "table": "gdelt_tone_daily",
        "description": "GDELT DOC 2.0 daily tone and volume for articles with themes ECON_STOCKMARKET or EPU_ECONOMY, by source country.",
        "grain": "One row is one source country on one calendar date.",
        "key": ["date", "country"],
        "columns": COLUMN_SPECS,
        "rows": rows,
        "date_min": date_min,
        "date_max": date_max,
        "sources": [
            {
                "name": "GDELT DOC 2.0 API (timelinetone, timelinevolraw)",
                "url": GDELT_URL,
                "fetched_at": FETCHED_AT,
                "sha256": sha256_file(INPUT_CSV),
                "license": GDELT_LICENSE,
            }
        ],
        "built_at": datetime.now(timezone.utc).isoformat(),
        "build_script": "build/gdelt_tone_daily.py",
        "notes": "Missing in every country 2025-06-15..2025-07-01; volume collapses after 2026-10.",
    }

    OUT_CATALOG.parent.mkdir(parents=True, exist_ok=True)
    with OUT_CATALOG.open("w", encoding="utf-8") as f:
        json.dump(catalog, f, indent=2)
        f.write("\n")

    print(f"rows: {rows}, countries: {n_countries}, date range: {date_min} to {date_max}")


if __name__ == "__main__":
    main()
