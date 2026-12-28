"""Build lake/firm_tpu_quarterly and lake/retail_release_dates."""

from __future__ import annotations

import hashlib
import json
import os
import re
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
MANIFEST_PATH = INPUT_ROOT / "manifest.json"
REPO_ROOT = Path(__file__).resolve().parent.parent

FIRM_TPU_LICENSE = "Caldara and Iacoviello, matteoiacoviello.com: free, cite the source"
CENSUS_LICENSE = "U.S. Census Bureau, public domain"

FIRM_TPU_COLUMNS = [
    {"name": "quarter", "type": "string", "description": "Calendar quarter in uppercase YYYYQn form."},
    {"name": "quarter_end", "type": "date32", "description": "Last calendar day of the quarter."},
    {"name": "firm", "type": "string", "description": "Firm ticker as provided by the source."},
    {"name": "conm", "type": "string", "description": "Company name."},
    {"name": "tpu_share", "type": "float64", "description": "Firm-level trade policy uncertainty share."},
]

RETAIL_COLUMNS = [
    {"name": "release_date", "type": "date32", "description": "Scheduled Advance Monthly Retail Sales release date."},
    {"name": "reference_month", "type": "date32", "description": "First day of the reference month, one month before the release date, or null if delayed by shutdown."},
    {"name": "delayed_shutdown", "type": "bool", "description": "True if the release was delayed due to the lapse in federal funding."},
]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_sources() -> dict[str, dict[str, str]]:
    with MANIFEST_PATH.open("r", encoding="utf-8") as f:
        manifest = json.load(f)
    return {
        entry["name"]: {
            "name": entry["name"],
            "url": entry["url"],
            "fetched_at": entry["read_at"],
            "sha256": entry["sha256"],
        }
        for entry in manifest
    }


def source_record(
    sources: dict[str, dict[str, str]], name: str, license_text: str
) -> dict[str, str]:
    entry = sources[name]
    return {
        "name": entry["name"],
        "url": entry["url"],
        "fetched_at": entry["fetched_at"],
        "sha256": entry["sha256"],
        "license": license_text,
    }


def write_table(
    *,
    table_name: str,
    frame: pd.DataFrame,
    schema: pa.Schema,
    column_specs: list[dict[str, str]],
    description: str,
    grain: str,
    key: list[str],
    sources: list[dict[str, str]],
    date_column: str,
    notes: str | None = None,
) -> tuple[int, str | None, str | None]:
    parquet_path = REPO_ROOT / "lake" / f"{table_name}.parquet"
    catalog_path = REPO_ROOT / "lake" / "catalog" / f"{table_name}.json"

    frame = frame.sort_values(key, kind="mergesort").reset_index(drop=True)
    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(frame, schema=schema, preserve_index=False)
    pq.write_table(table, parquet_path, compression="zstd")

    rows = int(len(frame))
    if rows:
        date_min = pd.Timestamp(frame[date_column].min()).date().isoformat()
        date_max = pd.Timestamp(frame[date_column].max()).date().isoformat()
    else:
        date_min = None
        date_max = None

    catalog = {
        "table": table_name,
        "description": description,
        "grain": grain,
        "key": key,
        "columns": column_specs,
        "rows": rows,
        "date_min": date_min,
        "date_max": date_max,
        "sources": sources,
        "built_at": datetime.now(timezone.utc).isoformat(),
        "build_script": "build/cause_misc.py",
    }
    if notes is not None:
        catalog["notes"] = notes

    catalog_path.parent.mkdir(parents=True, exist_ok=True)
    with catalog_path.open("w", encoding="utf-8") as f:
        json.dump(catalog, f, indent=2)
        f.write("\n")

    return rows, date_min, date_max


def build_firm_tpu(sources: dict[str, dict[str, str]]) -> None:
    input_path = INPUT_ROOT / "tpu_firm_tpu.csv"
    raw = pd.read_csv(input_path)

    tpu_share = pd.to_numeric(raw["tpuashare"], errors="coerce")
    valid = raw.loc[tpu_share.notna()].copy()
    valid["tpu_share"] = tpu_share.loc[valid.index].astype("float64")

    quarter_raw = valid["quarter"].astype("string").str.strip().str.lower()
    quarter_match = quarter_raw.str.extract(r"^(\d{4})q([1-4])$")
    valid = valid.loc[quarter_match.notna().all(axis=1)].copy()
    quarter_match = quarter_match.loc[valid.index]
    valid["quarter"] = (
        quarter_match[0].astype("string") + "Q" + quarter_match[1].astype("string")
    )
    periods = pd.PeriodIndex(valid["quarter"], freq="Q-DEC")
    valid["quarter_end"] = periods.to_timestamp(how="end").date

    valid["firm"] = valid["firm"].astype("string")
    valid["conm"] = valid["conm"].astype("string")
    frame = valid[["quarter", "quarter_end", "firm", "conm", "tpu_share"]].copy()

    key = ["quarter", "firm", "conm"]
    duplicate_rows = int(frame.duplicated(subset=key, keep=False).sum())
    notes = None
    if duplicate_rows:
        notes = (
            f"{duplicate_rows} rows have duplicate (quarter, firm, conm) keys; "
            "all rows are retained."
        )
        print(f"firm_tpu_quarterly duplicate-key rows retained: {duplicate_rows}")

    schema = pa.schema(
        [
            ("quarter", pa.string()),
            ("quarter_end", pa.date32()),
            ("firm", pa.string()),
            ("conm", pa.string()),
            ("tpu_share", pa.float64()),
        ]
    )
    rows, date_min, date_max = write_table(
        table_name="firm_tpu_quarterly",
        frame=frame,
        schema=schema,
        column_specs=FIRM_TPU_COLUMNS,
        description="Quarterly firm-level trade policy uncertainty shares.",
        grain="One row is one firm's trade policy uncertainty share for a quarter and company.",
        key=key,
        sources=[source_record(sources, "tpu_firm_tpu.csv", FIRM_TPU_LICENSE)],
        date_column="quarter_end",
        notes=notes,
    )
    print(f"firm_tpu_quarterly: rows: {rows}, date range: {date_min} to {date_max}")


def build_retail_release_dates(sources: dict[str, dict[str, str]]) -> None:
    input_path = INPUT_ROOT / "retail_release_dates.xlsx"
    sheet = pd.read_excel(input_path, header=None)

    records: list[dict[str, object]] = []
    for row_index in range(4, len(sheet)):
        year_value = sheet.iat[row_index, 0]
        if pd.isna(year_value):
            break
        year_text = str(year_value).strip()
        if not re.fullmatch(r"\d{4}(?:\.0)?", year_text):
            break
        year = int(float(year_text))

        for column_index in range(1, 13):
            day_value = sheet.iat[row_index, column_index]
            if pd.isna(day_value):
                continue
            month = column_index
            for part in str(day_value).split(","):
                part = part.strip()
                if not part:
                    continue
                delayed = part.endswith("**")
                day = int(part.replace("*", "").strip())
                release = pd.Timestamp(year=year, month=month, day=day).date()
                reference = None if delayed else (
                    pd.Timestamp(release) - pd.DateOffset(months=1)
                ).replace(day=1).date()
                records.append(
                    {
                        "release_date": release,
                        "reference_month": reference,
                        "delayed_shutdown": delayed,
                    }
                )

    frame = pd.DataFrame(
        records,
        columns=["release_date", "reference_month", "delayed_shutdown"],
    )
    if frame["release_date"].duplicated().any():
        duplicates = frame.loc[
            frame["release_date"].duplicated(keep=False), "release_date"
        ].tolist()
        raise ValueError(f"Duplicate retail release dates: {duplicates}")
    frame["delayed_shutdown"] = frame["delayed_shutdown"].astype(bool)
    schema = pa.schema(
        [
            ("release_date", pa.date32()),
            ("reference_month", pa.date32()),
            ("delayed_shutdown", pa.bool_()),
        ]
    )
    rows, date_min, date_max = write_table(
        table_name="retail_release_dates",
        frame=frame,
        schema=schema,
        column_specs=RETAIL_COLUMNS,
        description="Scheduled Advance Monthly Retail Sales release dates and corresponding reference months.",
        grain="One row is one scheduled retail sales release date.",
        key=["release_date"],
        sources=[source_record(sources, "retail_release_dates.xlsx", CENSUS_LICENSE)],
        date_column="release_date",
        notes=(
            "Advance Monthly Retail Sales release dates; reference_month assumes "
            "the one-month lag stated in the sheet for non-delayed releases. "
            "Cells marked ** are delayed due to the impacts of the lapse in "
            "federal funding and had a 1 to 2 month lag; reference_month is null "
            "for these releases because the lag is uncertain. Cells containing "
            "multiple comma-separated days produce one row per release date."
        ),
    )
    print(f"retail_release_dates: rows: {rows}, date range: {date_min} to {date_max}")


def main() -> None:
    sources = load_sources()
    build_firm_tpu(sources)
    build_retail_release_dates(sources)


if __name__ == "__main__":
    main()
