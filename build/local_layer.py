from __future__ import annotations

import json
from datetime import date, datetime
from itertools import combinations
from pathlib import Path

import duckdb
import lancedb
import networkx as nx
import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import HashingVectorizer

ROOT = Path(__file__).resolve().parents[1]
LAKE = ROOT / "lake"
LOCAL = ROOT / "local"


def clean(value):
    if value is None or pd.isna(value):
        return ""
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, np.generic):
        return value.item()
    return value


def main():
    LOCAL.mkdir(parents=True, exist_ok=True)
    parquet_files = sorted(LAKE.glob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No parquet files found in {LAKE}")

    db_path = LOCAL / "lake.duckdb"
    if db_path.exists():
        db_path.unlink()
    con = duckdb.connect(str(db_path))

    for path in parquet_files:
        escaped = str(path.resolve()).replace("'", "''")
        con.execute(
            f'CREATE VIEW "{path.stem}" AS SELECT * FROM read_parquet(\'{escaped}\')'
        )

    stems = {path.stem for path in parquet_files}
    if "news_events" not in stems:
        raise RuntimeError("lake/news_events.parquet is required")
    con.execute("CREATE VIEW news_unique AS SELECT * FROM news_events WHERE first_seen")

    con.execute("""
        CREATE TABLE catalog (
            table_name VARCHAR, description VARCHAR, grain VARCHAR,
            rows BIGINT, date_min VARCHAR, date_max VARCHAR, catalog_json VARCHAR
        )
    """)
    catalog_rows = []
    for path in sorted((LAKE / "catalog").glob("*.json")):
        payload = json.loads(path.read_text())
        entries = payload if isinstance(payload, list) else payload.get("tables", [payload]) if isinstance(payload, dict) else []
        for item in entries:
            if not isinstance(item, dict):
                continue
            catalog_rows.append((
                str(item.get("table_name", item.get("name", path.stem))),
                str(item.get("description") or ""), str(item.get("grain") or ""),
                item.get("rows", item.get("row_count")),
                None if item.get("date_min") is None else str(item["date_min"]),
                None if item.get("date_max") is None else str(item["date_max"]),
                json.dumps(item, default=str),
            ))
    if catalog_rows:
        con.executemany("INSERT INTO catalog VALUES (?, ?, ?, ?, ?, ?, ?)", catalog_rows)

    events = con.execute("SELECT * FROM news_events WHERE first_seen = TRUE").fetchdf()
    if events.empty:
        raise RuntimeError("No first_seen news events found")
    required = {"dedup_key", "published_at", "source", "url", "headline", "summary", "event_type", "sentiment", "severity", "file_path", "event_index"}
    missing = required - set(events.columns)
    if missing:
        raise RuntimeError(f"news_events missing columns: {sorted(missing)}")

    entity_map = {}
    if "news_event_entities" in stems:
        entity_df = con.execute("SELECT file_path, event_index, ticker FROM news_event_entities").fetchdf()
        for row in entity_df.itertuples(index=False):
            entity_map.setdefault((row.file_path, row.event_index), set()).add(str(row.ticker))

    vectorizer = HashingVectorizer(
        n_features=512, alternate_sign=False, norm="l2",
        ngram_range=(1, 2), stop_words="english", dtype=np.float32,
    )
    records = []
    graph = nx.Graph()
    pair_weights = {}

    for row in events.to_dict(orient="records"):
        tickers = sorted(entity_map.get((row["file_path"], row["event_index"]), set()))
        headline = "" if pd.isna(row["headline"]) else str(row["headline"])
        summary = "" if pd.isna(row["summary"]) else str(row["summary"])
        source = "" if pd.isna(row["source"]) else str(row["source"])
        event_type = "" if pd.isna(row["event_type"]) else str(row["event_type"])
        sentiment = "" if pd.isna(row["sentiment"]) else str(row["sentiment"])
        published = clean(row["published_at"])
        published = published.isoformat() if hasattr(published, "isoformat") else str(published or "")
        text = headline + " " + summary

        records.append({
            "dedup_key": str(row["dedup_key"]), "published_at": published,
            "source": source, "url": clean(row["url"]), "headline": headline,
            "summary": summary, "event_type": event_type, "sentiment": sentiment,
            "severity": clean(row["severity"]), "entities": ", ".join(tickers),
            "text": text,
        })

        event_id = "event:" + str(row["dedup_key"])
        graph.add_node(event_id, kind="event", date=published[:10], event_type=event_type,
                       sentiment=sentiment, severity=str(clean(row["severity"])))
        type_id, source_id = "type:" + event_type, "source:" + source
        graph.add_node(type_id, kind="event_type")
        graph.add_node(source_id, kind="source")
        graph.add_edge(event_id, type_id)
        graph.add_edge(event_id, source_id)
        for ticker in tickers:
            entity_id = "entity:" + ticker
            graph.add_node(entity_id, kind="entity")
            graph.add_edge(event_id, entity_id)
        for left, right in combinations(tickers, 2):
            pair_weights[(left, right)] = pair_weights.get((left, right), 0) + 1

    for (left, right), weight in pair_weights.items():
        graph.add_edge("entity:" + left, "entity:" + right, weight=int(weight))

    for _, attrs in graph.nodes(data=True):
        for key, value in list(attrs.items()):
            attrs[key] = clean(value)
    for _, _, attrs in graph.edges(data=True):
        for key, value in list(attrs.items()):
            attrs[key] = clean(value)
    nx.write_graphml(graph, LOCAL / "news_graph.graphml")

    settings = {
        "class": "sklearn.feature_extraction.text.HashingVectorizer",
        "n_features": 512, "alternate_sign": False, "norm": "l2",
        "ngram_range": [1, 2], "stop_words": "english", "dtype": "float32",
    }
    (LOCAL / "lancedb_vectorizer.json").write_text(json.dumps(settings, indent=2) + "\n")

    matrix = vectorizer.transform([record["text"] for record in records]).astype(np.float32)
    for index, record in enumerate(records):
        record["vector"] = matrix.getrow(index).toarray().ravel().tolist()

    lance = lancedb.connect(str(LOCAL / "lancedb"))
    table = lance.create_table("news", data=records, mode="overwrite")
    query_vector = vectorizer.transform(["oil prices Strait of Hormuz"]).astype(np.float32).toarray()[0]
    matches = table.search(query_vector).limit(3).to_list()
    print("Smoke search top 3 headlines:")
    for match in matches:
        print(match.get("headline", ""))

    weighted_degree = {}
    for node, attrs in graph.nodes(data=True):
        if attrs.get("kind") == "entity":
            weighted_degree[node.removeprefix("entity:")] = sum(
                int(edge_attrs.get("weight", 1))
                for neighbor, edge_attrs in graph[node].items()
                if graph.nodes[neighbor].get("kind") == "entity"
            )
    print(f"Graph nodes: {graph.number_of_nodes()}, edges: {graph.number_of_edges()}")
    print("Top 10 entities by weighted degree:")
    for ticker, degree in sorted(weighted_degree.items(), key=lambda item: (-item[1], item[0]))[:10]:
        print(f"{ticker}: {degree}")

    print(
        f"Summary: DuckDB views={len(parquet_files) + 1}, "
        f"LanceDB rows={table.count_rows()}, graph nodes={graph.number_of_nodes()}, "
        f"graph edges={graph.number_of_edges()}"
    )
    con.close()


if __name__ == "__main__":
    main()
