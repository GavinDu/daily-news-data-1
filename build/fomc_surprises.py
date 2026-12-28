"""Build FOMC event and monetary-policy-surprise tables and catalogs."""

from __future__ import annotations

import hashlib
import json
import os
import zipfile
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
MANIFEST_PATH = INPUT_ROOT / "manifest.json"

EVENTS_PARQUET = REPO_ROOT / "lake" / "fomc_events.parquet"
EVENTS_CATALOG = REPO_ROOT / "lake" / "catalog" / "fomc_events.json"
MPS_PARQUET = REPO_ROOT / "lake" / "fomc_mps.parquet"
MPS_CATALOG = REPO_ROOT / "lake" / "catalog" / "fomc_mps.json"

LICENSE = "Federal Reserve Bank of San Francisco, public research data; cite the source"

EVENT_VALUE_COLUMNS = [
    "MP1", "MP2",
    *(f"FF{i}" for i in range(1, 7)),
    *(f"ED{i}" for i in range(1, 9)),
    "OIS1Y", "OIS2Y", "UST3M", "UST6M", "UST2Y", "UST5Y",
    "UST10Y", "UST30Y", "TIPS5Y", "TIPS10Y", "TIPS30Y",
    "SP500", "SPFUT", "DXY", "EURUSD", "USDJPY",
]

EVENT_COLUMN_SPECS = [
    {"name": "date", "type": "date32", "description": "FOMC announcement date (YYYY-MM-DD)."},
    {"name": "event_time", "type": "timestamp[us]", "description": "Announcement time as supplied, timezone-naive US Eastern local time."},
    {"name": "sep", "type": "bool", "description": "Whether the event included a Summary of Economic Projections (SEP)."},
    {"name": "unscheduled", "type": "bool", "description": "Whether the FOMC event was unscheduled."},
    {"name": "press_conference", "type": "bool", "description": "Whether the event included a press conference (PC)."},
    *[
        {"name": column.lower(), "type": "float64", "description": f"{column} market-price change; units as in the source."}
        for column in EVENT_VALUE_COLUMNS
    ],
]

MPS_KINDS = {
    "STMT": "statement",
    "PC": "press_conference",
    "ME": "monetary_event",
    "MIN": "minutes",
}

MPS_COLUMN_SPECS = [
    {"name": "date", "type": "date32", "description": "FOMC-related event date (YYYY-MM-DD)."},
    {"name": "kind", "type": "string", "description": "Monetary-policy surprise category."},
    {"name": "mps", "type": "float64", "description": "Monetary-policy surprise measure; units as in the source."},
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

    if not isinstance(manifest, list):
        raise ValueError("manifest.json must contain a JSON list")

    sources: dict[str, dict[str, str]] = {}
    for entry in manifest:
        name = str(entry["name"])
        actual_sha256 = sha256_file(INPUT_ROOT / name)
        expected_sha256 = str(entry["sha256"])
        if actual_sha256.lower() != expected_sha256.lower():
            raise ValueError(
                f"SHA-256 mismatch for {name}: expected {expected_sha256}, got {actual_sha256}"
            )
        sources[name] = {
            "name": name,
            "url": str(entry["url"]),
            "fetched_at": str(entry["read_at"]),
            "sha256": expected_sha256,
            "license": LICENSE,
        }
    return sources


def source_record(sources: dict[str, dict[str, str]], name: str) -> dict[str, str]:
    try:
        return sources[name]
    except KeyError as exc:
        raise KeyError(f"{name} is missing from {MANIFEST_PATH}") from exc


def assert_unique_key(df: pd.DataFrame, table_name: str, key: list[str]) -> None:
    duplicates = df.duplicated(subset=key, keep=False)
    if duplicates.any():
        examples = df.loc[duplicates, key].head(10).to_dict(orient="records")
        raise ValueError(f"{table_name} has duplicate key {key}: {examples}")


def date_bounds(df: pd.DataFrame) -> tuple[str | None, str | None]:
    if df.empty:
        return None, None
    return df["date"].min().isoformat(), df["date"].max().isoformat()


def write_table_and_catalog(
    *,
    df: pd.DataFrame,
    schema: pa.Schema,
    parquet_path: Path,
    catalog_path: Path,
    table_name: str,
    description: str,
    grain: str,
    key: list[str],
    columns: list[dict[str, str]],
    sources: list[dict[str, str]],
    notes: str | None = None,
) -> tuple[int, str | None, str | None]:
    rows = int(len(df))
    date_min, date_max = date_bounds(df)

    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
    pq.write_table(table, parquet_path, compression="zstd")

    catalog = {
        "table": table_name,
        "description": description,
        "grain": grain,
        "key": key,
        "columns": columns,
        "rows": rows,
        "date_min": date_min,
        "date_max": date_max,
        "sources": sources,
        "built_at": datetime.now(timezone.utc).isoformat(),
        "build_script": "build/fomc_surprises.py",
    }
    if notes is not None:
        catalog["notes"] = notes

    catalog_path.parent.mkdir(parents=True, exist_ok=True)
    with catalog_path.open("w", encoding="utf-8") as f:
        json.dump(catalog, f, indent=2)
        f.write("\n")

    return rows, date_min, date_max


def build_events() -> pd.DataFrame:
    source = pd.read_excel(INPUT_ROOT / "usmpd.xlsx", sheet_name="Monetary Events")
    required = ["Date", "date_time", "SEP", "Unscheduled", "PC", *EVENT_VALUE_COLUMNS]
    missing = [column for column in required if column not in source.columns]
    if missing:
        raise ValueError(f"usmpd.xlsx is missing required columns: {missing}")

    def as_bool(series: pd.Series) -> pd.Series:
        normalized = series.astype("string").str.strip().str.lower()
        mapped = normalized.map({
            "1": True, "true": True, "yes": True, "y": True,
            "0": False, "false": False, "no": False, "n": False,
        })
        numeric = pd.to_numeric(series, errors="coerce")
        mapped = mapped.where(mapped.notna(), numeric.map({1: True, 0: False}))
        return mapped.astype("boolean")

    out = pd.DataFrame({
        "date": pd.to_datetime(source["Date"], errors="raise").dt.date,
        "event_time": pd.to_datetime(source["date_time"], errors="raise"),
        "sep": as_bool(source["SEP"]),
        "unscheduled": as_bool(source["Unscheduled"]),
        "press_conference": as_bool(source["PC"]),
    })
    for column in EVENT_VALUE_COLUMNS:
        out[column.lower()] = pd.to_numeric(source[column], errors="coerce").astype("float64")

    out = out[[
        "date", "event_time", "sep", "unscheduled", "press_conference",
        *(column.lower() for column in EVENT_VALUE_COLUMNS),
    ]]
    out = out.sort_values(["date"], kind="mergesort").reset_index(drop=True)
    assert_unique_key(out, "fomc_events", ["date"])
    return out


def build_mps() -> pd.DataFrame:
    with zipfile.ZipFile(INPUT_ROOT / "monetary_policy_surprises.zip") as archive:
        with archive.open("mps.csv") as f:
            statement = pd.read_csv(f, na_values="NA")
        with archive.open("mps_minutes.csv") as f:
            minutes = pd.read_csv(f, na_values="NA")

    frames: list[pd.DataFrame] = []
    for source_column, kind in MPS_KINDS.items():
        source_frame = minutes if source_column == "MIN" else statement
        if source_column not in source_frame.columns or "Date" not in source_frame.columns:
            raise ValueError(f"Missing Date or {source_column} in the monetary-policy surprise archive")
        values = pd.to_numeric(source_frame[source_column], errors="coerce")
        valid = values.notna()
        frames.append(pd.DataFrame({
            "date": pd.to_datetime(source_frame.loc[valid, "Date"], errors="raise").dt.date,
            "kind": kind,
            "mps": values.loc[valid].astype("float64"),
        }))

    out = pd.concat(frames, ignore_index=True)
    out = out.sort_values(["date", "kind"], kind="mergesort").reset_index(drop=True)
    assert_unique_key(out, "fomc_mps", ["date", "kind"])
    return out


def main() -> None:
    sources = load_sources()

    events = build_events()
    event_schema = pa.schema([
        ("date", pa.date32()),
        ("event_time", pa.timestamp("us")),
        ("sep", pa.bool_()),
        ("unscheduled", pa.bool_()),
        ("press_conference", pa.bool_()),
        *((column.lower(), pa.float64()) for column in EVENT_VALUE_COLUMNS),
    ])
    event_rows, event_min, event_max = write_table_and_catalog(
        df=events,
        schema=event_schema,
        parquet_path=EVENTS_PARQUET,
        catalog_path=EVENTS_CATALOG,
        table_name="fomc_events",
        description="Market-price changes in narrow windows around FOMC announcements from the SF Fed USMPD.",
        grain="One row is one FOMC announcement date.",
        key=["date"],
        columns=EVENT_COLUMN_SPECS,
        sources=[source_record(sources, "usmpd.xlsx")],
        notes=(
            "Changes in market prices in a narrow window around each FOMC announcement "
            "(USMPD, SF Fed). Units as in the source."
        ),
    )

    mps = build_mps()
    mps_schema = pa.schema([
        ("date", pa.date32()),
        ("kind", pa.string()),
        ("mps", pa.float64()),
    ])
    mps_rows, mps_min, mps_max = write_table_and_catalog(
        df=mps,
        schema=mps_schema,
        parquet_path=MPS_PARQUET,
        catalog_path=MPS_CATALOG,
        table_name="fomc_mps",
        description="Long-format monetary-policy surprise measures from the SF Fed.",
        grain="One row is one monetary-policy surprise category on one date.",
        key=["date", "kind"],
        columns=MPS_COLUMN_SPECS,
        sources=[source_record(sources, "monetary_policy_surprises.zip")],
    )

    print(f"fomc_events rows: {event_rows}, date range: {event_min} to {event_max}")
    print(f"fomc_mps rows: {mps_rows}, date range: {mps_min} to {mps_max}")


if __name__ == "__main__":
    main()
