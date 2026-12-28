"""Build lake/uncertainty_daily.parquet and its catalog entry."""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

INPUT_ROOT = Path(
    os.environ.get(
        "RFA_CAUSE_INPUTS",
        Path.home() / "projects" / "cause-inputs" / "2026-12-26",
    )
)
REPO_ROOT = Path(__file__).resolve().parent.parent
OUT_PARQUET = REPO_ROOT / "lake" / "uncertainty_daily.parquet"
OUT_CATALOG = REPO_ROOT / "lake" / "catalog" / "uncertainty_daily.json"
MANIFEST_PATH = INPUT_ROOT / "manifest.json"

EPU_LICENSE = "Baker, Bloom and Davis, policyuncertainty.com: free, cite the source"
GPR_LICENSE = "Caldara and Iacoviello, matteoiacoviello.com: free, cite the source"

COLUMN_SPECS = [
    {"name": "date", "type": "date32", "description": "Observation date (YYYY-MM-DD, timezone-naive)."},
    {"name": "series", "type": "string", "description": "Uncertainty index series identifier."},
    {"name": "value", "type": "float64", "description": "Daily uncertainty index value."},
    {"name": "source_file", "type": "string", "description": "Input source file name."},
]

SERIES_SOURCES = {
    "epu_us_daily": ("epu_daily.csv", EPU_LICENSE),
    "emv_infectious_daily": ("emv_infectious_daily.csv", EPU_LICENSE),
    "gprd": ("gpr_data_gpr_daily_recent.xls", GPR_LICENSE),
    "gprd_act": ("gpr_data_gpr_daily_recent.xls", GPR_LICENSE),
    "gprd_threat": ("gpr_data_gpr_daily_recent.xls", GPR_LICENSE),
    "tpu_daily": ("tpu_tpu_web_latest.xlsx", GPR_LICENSE),
}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def date_from_parts(df: pd.DataFrame) -> pd.Series:
    return pd.to_datetime(
        {
            "year": pd.to_numeric(df["year"], errors="coerce"),
            "month": pd.to_numeric(df["month"], errors="coerce"),
            "day": pd.to_numeric(df["day"], errors="coerce"),
        },
        errors="coerce",
    ).dt.date


def make_series(
    dates: pd.Series, values: pd.Series, series: str, source_file: str
) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "date": dates,
            "series": series,
            "value": pd.to_numeric(values, errors="coerce").astype("float64"),
            "source_file": source_file,
        }
    ).dropna(subset=["date", "value"])


def main() -> None:
    with MANIFEST_PATH.open("r", encoding="utf-8") as f:
        manifest = json.load(f)

    manifest_by_name = {entry["name"]: entry for entry in manifest}
    frames: list[pd.DataFrame] = []

    # Baker, Bloom and Davis daily economic policy uncertainty.
    epu_file = "epu_daily.csv"
    epu = pd.read_csv(INPUT_ROOT / epu_file)
    frames.append(
        make_series(
            date_from_parts(epu),
            epu["daily_policy_index"],
            "epu_us_daily",
            epu_file,
        )
    )

    # Baker, Bloom and Davis infectious-disease equity market volatility.
    emv_file = "emv_infectious_daily.csv"
    emv = pd.read_csv(INPUT_ROOT / emv_file)
    frames.append(
        make_series(
            date_from_parts(emv),
            emv["daily_infect_emv_index"],
            "emv_infectious_daily",
            emv_file,
        )
    )

    # Caldara and Iacoviello geopolitical risk; retain only the three requested series.
    gpr_file = "gpr_data_gpr_daily_recent.xls"
    gpr = pd.read_excel(INPUT_ROOT / gpr_file, sheet_name=0, header=0)
    gpr_dates = pd.to_datetime(
        gpr["DAY"].astype("Int64").astype("string"),
        format="%Y%m%d",
        errors="coerce",
    ).dt.date
    for column, series in (
        ("GPRD", "gprd"),
        ("GPRD_ACT", "gprd_act"),
        ("GPRD_THREAT", "gprd_threat"),
    ):
        frames.append(make_series(gpr_dates, gpr[column], series, gpr_file))

    # Caldara and Iacoviello trade policy uncertainty.
    tpu_file = "tpu_tpu_web_latest.xlsx"
    tpu = pd.read_excel(INPUT_ROOT / tpu_file, sheet_name="TPU_DAILY")
    tpu_dates = pd.to_datetime(tpu["DATE"], errors="coerce").dt.date
    frames.append(make_series(tpu_dates, tpu["TPUD_index"], "tpu_daily", tpu_file))

    combined = pd.concat(frames, ignore_index=True)
    combined["series"] = combined["series"].astype("string")
    combined["value"] = combined["value"].astype("float64")
    combined["source_file"] = combined["source_file"].astype("string")

    duplicate_mask = combined.duplicated(subset=["date", "series"], keep=False)
    if duplicate_mask.any():
        duplicates = combined.loc[duplicate_mask, ["date", "series"]]
        raise ValueError(
            "Duplicate (date, series) keys found: "
            + duplicates.to_dict(orient="records").__repr__()
        )

    combined = combined.sort_values(
        ["series", "date"], kind="mergesort"
    ).reset_index(drop=True)

    schema = pa.schema(
        [
            ("date", pa.date32()),
            ("series", pa.string()),
            ("value", pa.float64()),
            ("source_file", pa.string()),
        ]
    )

    OUT_PARQUET.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(combined, schema=schema, preserve_index=False)
    pq.write_table(table, OUT_PARQUET, compression="zstd")

    rows = int(len(combined))
    date_min = combined["date"].min().isoformat() if rows else None
    date_max = combined["date"].max().isoformat() if rows else None

    sources: list[dict[str, str]] = []
    for file_name in dict.fromkeys(file_name for file_name, _ in SERIES_SOURCES.values()):
        entry = manifest_by_name[file_name]
        input_path = INPUT_ROOT / file_name
        actual_sha256 = sha256_file(input_path)
        if actual_sha256 != entry["sha256"]:
            raise ValueError(f"SHA-256 mismatch for {file_name}")

        license_text = next(
            license_text
            for source_file, license_text in SERIES_SOURCES.values()
            if source_file == file_name
        )
        sources.append(
            {
                "name": entry["name"],
                "url": entry["url"],
                "fetched_at": entry["read_at"],
                "sha256": entry["sha256"],
                "license": license_text,
            }
        )

    series_catalog = []
    for series, (source_file, _) in SERIES_SOURCES.items():
        subset = combined.loc[combined["series"] == series]
        series_rows = int(len(subset))
        series_catalog.append(
            {
                "series": series,
                "source_file": source_file,
                "date_min": subset["date"].min().isoformat() if series_rows else None,
                "date_max": subset["date"].max().isoformat() if series_rows else None,
                "rows": series_rows,
            }
        )

    catalog = {
        "table": "uncertainty_daily",
        "description": "Daily news-based uncertainty indexes: US economic policy uncertainty, infectious-disease equity volatility, geopolitical risk, trade policy uncertainty.",
        "grain": "One row is one uncertainty index series on one calendar date.",
        "key": ["date", "series"],
        "columns": COLUMN_SPECS,
        "rows": rows,
        "date_min": date_min,
        "date_max": date_max,
        "sources": sources,
        "series": series_catalog,
        "built_at": datetime.now(timezone.utc).isoformat(),
        "build_script": "build/uncertainty_daily.py",
    }

    OUT_CATALOG.parent.mkdir(parents=True, exist_ok=True)
    with OUT_CATALOG.open("w", encoding="utf-8") as f:
        json.dump(catalog, f, indent=2)
        f.write("\n")

    print(f"rows: {rows}, series: {len(series_catalog)}, date range: {date_min} to {date_max}")


if __name__ == "__main__":
    main()
