"""Build news snapshot, event, and event-entity lake tables and catalogs."""

from __future__ import annotations

import hashlib
import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parent.parent
NEWS_ROOT = REPO_ROOT / "raw" / "daily-news-data-1"
OUT_DIR = REPO_ROOT / "lake"
CATALOG_DIR = OUT_DIR / "catalog"

SOURCE_NAME = "GavinDu/daily-news-data-1 main"
SOURCE_URL = "https://github.com/GavinDu/daily-news-data-1"
SOURCE_LICENSE = "Headlines and links from public news sources; see each url"

SNAPSHOT_COLUMNS = [
    {"name": "file_path", "type": "string", "description": "Snapshot path relative to the source clone."},
    {"name": "producer", "type": "string", "description": "Producer recorded in snapshot metadata."},
    {"name": "backfill", "type": "bool", "description": "Whether the snapshot is a backfill."},
    {"name": "generated_at", "type": "timestamp[us, tz=UTC]", "description": "UTC timestamp when the snapshot was generated."},
    {"name": "collection_window_start", "type": "timestamp[us, tz=UTC]", "description": "Start of the snapshot collection window."},
    {"name": "collection_window_end", "type": "timestamp[us, tz=UTC]", "description": "End of the snapshot collection window."},
    {"name": "status", "type": "string", "description": "Snapshot collection status."},
    {"name": "event_count", "type": "int64", "description": "Number of events in the snapshot."},
    {"name": "sha256", "type": "string", "description": "SHA-256 digest of the snapshot file."},
]

EVENT_COLUMNS = [
    {"name": "file_path", "type": "string", "description": "Snapshot path relative to the source clone."},
    {"name": "event_index", "type": "int32", "description": "Zero-based position in the snapshot events array."},
    {"name": "event_id", "type": "string", "description": "Optional source event identifier."},
    {"name": "published_at", "type": "timestamp[us, tz=UTC]", "description": "UTC publication timestamp."},
    {"name": "fetched_at", "type": "timestamp[us, tz=UTC]", "description": "UTC timestamp when the event was fetched."},
    {"name": "source", "type": "string", "description": "News publisher or source."},
    {"name": "url", "type": "string", "description": "URL of the source article."},
    {"name": "headline", "type": "string", "description": "Article headline."},
    {"name": "summary", "type": "string", "description": "Optional article summary."},
    {"name": "event_type", "type": "string", "description": "Event classification."},
    {"name": "sentiment", "type": "float64", "description": "Event sentiment score."},
    {"name": "severity", "type": "float64", "description": "Event severity score."},
    {"name": "reliability", "type": "float64", "description": "Event reliability score."},
    {"name": "dedup_key", "type": "string", "description": "Cross-snapshot story identity key."},
    {"name": "producer", "type": "string", "description": "Producer recorded in the containing snapshot."},
    {"name": "entity_count", "type": "int32", "description": "Number of distinct non-empty normalized ticker entities."},
    {"name": "first_seen", "type": "bool", "description": "True for the earliest snapshot occurrence of this dedup_key."},
]

ENTITY_COLUMNS = [
    {"name": "file_path", "type": "string", "description": "Snapshot path relative to the source clone."},
    {"name": "event_index", "type": "int32", "description": "Zero-based position in the snapshot events array."},
    {"name": "ticker", "type": "string", "description": "Ticker entity, stripped and upper case."},
    {"name": "dedup_key", "type": "string", "description": "Event story identity key."},
]

SNAPSHOT_SCHEMA = pa.schema([
    ("file_path", pa.string()),
    ("producer", pa.string()),
    ("backfill", pa.bool_()),
    ("generated_at", pa.timestamp("us", tz="UTC")),
    ("collection_window_start", pa.timestamp("us", tz="UTC")),
    ("collection_window_end", pa.timestamp("us", tz="UTC")),
    ("status", pa.string()),
    ("event_count", pa.int64()),
    ("sha256", pa.string()),
])

EVENT_SCHEMA = pa.schema([
    ("file_path", pa.string()),
    ("event_index", pa.int32()),
    ("event_id", pa.string()),
    ("published_at", pa.timestamp("us", tz="UTC")),
    ("fetched_at", pa.timestamp("us", tz="UTC")),
    ("source", pa.string()),
    ("url", pa.string()),
    ("headline", pa.string()),
    ("summary", pa.string()),
    ("event_type", pa.string()),
    ("sentiment", pa.float64()),
    ("severity", pa.float64()),
    ("reliability", pa.float64()),
    ("dedup_key", pa.string()),
    ("producer", pa.string()),
    ("entity_count", pa.int32()),
    ("first_seen", pa.bool_()),
])

ENTITY_SCHEMA = pa.schema([
    ("file_path", pa.string()),
    ("event_index", pa.int32()),
    ("ticker", pa.string()),
    ("dedup_key", pa.string()),
])


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def parse_timestamp(value: object) -> pd.Timestamp:
    if value is None or value == "":
        return pd.NaT
    return pd.to_datetime(value, utc=True, format="ISO8601")


def normalized_tickers(entities: object) -> list[str]:
    if not isinstance(entities, list):
        return []
    return sorted({ticker.strip().upper() for ticker in entities if isinstance(ticker, str) and ticker.strip()})


def empty_frame(schema: pa.Schema, dtypes: dict[str, str]) -> pd.DataFrame:
    return pd.DataFrame({field.name: pd.Series(dtype=dtypes[field.name]) for field in schema})


def date_range(values: pd.Series) -> tuple[str | None, str | None]:
    valid = values.dropna()
    if valid.empty:
        return None, None
    return valid.min().date().isoformat(), valid.max().date().isoformat()


def write_table(
    name: str,
    frame: pd.DataFrame,
    schema: pa.Schema,
    columns: list[dict[str, str]],
    key: list[str],
    description: str,
    grain: str,
    sources: list[dict[str, str]],
    commit: str,
    date_values: pd.Series,
) -> None:
    frame = frame.sort_values(key, kind="mergesort").reset_index(drop=True)
    table = pa.Table.from_pandas(frame, schema=schema, preserve_index=False)
    pq.write_table(table, OUT_DIR / f"{name}.parquet", compression="zstd")

    date_min, date_max = date_range(date_values)
    catalog = {
        "table": name,
        "description": description,
        "grain": grain,
        "key": key,
        "columns": columns,
        "rows": int(len(frame)),
        "date_min": date_min,
        "date_max": date_max,
        "sources": sources,
        "built_at": datetime.now(timezone.utc).isoformat(),
        "build_script": "build/news_events.py",
        "commit": commit,
    }
    with (CATALOG_DIR / f"{name}.json").open("w", encoding="utf-8") as f:
        json.dump(catalog, f, indent=2)
        f.write("\n")


def main() -> None:
    if not NEWS_ROOT.is_dir():
        raise FileNotFoundError(f"News source clone not found: {NEWS_ROOT}")

    commit = subprocess.check_output(
        ["git", "-C", str(NEWS_ROOT), "rev-parse", "HEAD"], text=True
    ).strip()
    commit_time = subprocess.check_output(
        ["git", "-C", str(NEWS_ROOT), "log", "-1", "--format=%cI"], text=True
    ).strip()
    sources = [{
        "name": SOURCE_NAME,
        "url": SOURCE_URL,
        "fetched_at": commit_time,
        "sha256": commit,
        "license": SOURCE_LICENSE,
    }]

    snapshot_rows: list[dict[str, object]] = []
    event_rows: list[dict[str, object]] = []
    entity_rows: list[dict[str, object]] = []

    snapshot_paths = sorted((NEWS_ROOT / "data").rglob("*.json"))
    for path in snapshot_paths:
        relative_path = path.relative_to(NEWS_ROOT).as_posix()
        with path.open("r", encoding="utf-8") as f:
            snapshot = json.load(f)

        metadata = snapshot["metadata"]
        snapshot_events = snapshot["events"]
        generated_at = parse_timestamp(metadata.get("generated_at"))
        producer = metadata.get("producer")

        snapshot_rows.append({
            "file_path": relative_path,
            "producer": producer,
            "backfill": metadata.get("backfill"),
            "generated_at": generated_at,
            "collection_window_start": parse_timestamp(metadata.get("collection_window_start")),
            "collection_window_end": parse_timestamp(metadata.get("collection_window_end")),
            "status": metadata.get("status"),
            "event_count": len(snapshot_events),
            "sha256": sha256_file(path),
        })

        for event_index, event in enumerate(snapshot_events):
            tickers = normalized_tickers(event.get("entities"))
            dedup_key = event.get("dedup_key")
            event_rows.append({
                "file_path": relative_path,
                "event_index": event_index,
                "event_id": event.get("id"),
                "published_at": parse_timestamp(event.get("published_at")),
                "fetched_at": parse_timestamp(event.get("fetched_at")),
                "source": event.get("source"),
                "url": event.get("url"),
                "headline": event.get("headline"),
                "summary": event.get("summary"),
                "event_type": event.get("event_type"),
                "sentiment": event.get("sentiment"),
                "severity": event.get("severity"),
                "reliability": event.get("reliability"),
                "dedup_key": dedup_key,
                "producer": producer,
                "entity_count": len(tickers),
                "first_seen": False,
                "_snapshot_generated_at": generated_at,
            })
            for ticker in tickers:
                entity_rows.append({
                    "file_path": relative_path,
                    "event_index": event_index,
                    "ticker": ticker,
                    "dedup_key": dedup_key,
                })

    snapshots = pd.DataFrame(snapshot_rows)
    if snapshots.empty:
        snapshots = empty_frame(SNAPSHOT_SCHEMA, {
            "file_path": "string", "producer": "string", "backfill": "bool",
            "generated_at": "datetime64[ns, UTC]",
            "collection_window_start": "datetime64[ns, UTC]",
            "collection_window_end": "datetime64[ns, UTC]",
            "status": "string", "event_count": "int64", "sha256": "string",
        })
    else:
        for column in ("file_path", "producer", "status", "sha256"):
            snapshots[column] = snapshots[column].astype("string")
        snapshots["backfill"] = snapshots["backfill"].astype("boolean")
        snapshots["event_count"] = snapshots["event_count"].astype("int64")

    events = pd.DataFrame(event_rows)
    if events.empty:
        events = empty_frame(EVENT_SCHEMA, {
            "file_path": "string", "event_index": "int32", "event_id": "string",
            "published_at": "datetime64[ns, UTC]", "fetched_at": "datetime64[ns, UTC]",
            "source": "string", "url": "string", "headline": "string",
            "summary": "string", "event_type": "string", "sentiment": "float64",
            "severity": "float64", "reliability": "float64", "dedup_key": "string",
            "producer": "string", "entity_count": "int32", "first_seen": "bool",
        })
    else:
        first_occurrences = events.dropna(subset=["dedup_key"]).sort_values(
            ["_snapshot_generated_at", "file_path", "event_index"],
            kind="mergesort",
            na_position="last",
        )
        first_indices = first_occurrences.drop_duplicates("dedup_key", keep="first").index
        events.loc[first_indices, "first_seen"] = True
        events = events.drop(columns=["_snapshot_generated_at"])

        for column in ("file_path", "event_id", "source", "url", "headline", "summary", "event_type", "dedup_key", "producer"):
            events[column] = events[column].astype("string")
        events["event_index"] = events["event_index"].astype("int32")
        events["entity_count"] = events["entity_count"].astype("int32")
        events["first_seen"] = events["first_seen"].astype(bool)
        for column in ("sentiment", "severity", "reliability"):
            events[column] = pd.to_numeric(events[column], errors="coerce").astype("float64")

    entities = pd.DataFrame(entity_rows)
    if entities.empty:
        entities = empty_frame(ENTITY_SCHEMA, {
            "file_path": "string", "event_index": "int32",
            "ticker": "string", "dedup_key": "string",
        })
    else:
        entities["file_path"] = entities["file_path"].astype("string")
        entities["event_index"] = entities["event_index"].astype("int32")
        entities["ticker"] = entities["ticker"].astype("string")
        entities["dedup_key"] = entities["dedup_key"].astype("string")

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    CATALOG_DIR.mkdir(parents=True, exist_ok=True)

    write_table(
        "news_snapshots", snapshots, SNAPSHOT_SCHEMA, SNAPSHOT_COLUMNS,
        ["file_path"],
        "Metadata and integrity hashes for collected daily-news-data-1 JSON snapshots.",
        "One row is one JSON snapshot file.", sources, commit, snapshots["generated_at"],
    )
    write_table(
        "news_events", events, EVENT_SCHEMA, EVENT_COLUMNS,
        ["file_path", "event_index"],
        "News events as recorded in each snapshot, retaining repeated stories across snapshots.",
        "One row is one event occurrence at an index within a snapshot file.", sources, commit, events["published_at"],
    )
    write_table(
        "news_event_entities", entities, ENTITY_SCHEMA, ENTITY_COLUMNS,
        ["file_path", "event_index", "ticker"],
        "Ticker entities associated with each news event occurrence.",
        "One row is one normalized ticker entity on one event occurrence in a snapshot.", sources, commit, events["published_at"],
    )

    print(
        "rows: "
        f"news_snapshots={len(snapshots)}, "
        f"news_events={len(events)}, "
        f"news_event_entities={len(entities)}"
    )


if __name__ == "__main__":
    main()
