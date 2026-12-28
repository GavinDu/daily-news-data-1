# Conventions for every build script

- Python: .venv/bin/python (pandas, pyarrow, duckdb installed).
- Work only inside this folder. Read inputs from the paths given; never modify them.
- One script per source: build/<table>.py, runnable as `.venv/bin/python build/<table>.py`.
- Output: lake/<table>.parquet (pyarrow, zstd compression), sorted by its key columns.
- Catalog entry: lake/catalog/<table>.json with exactly these keys:
  table, description, grain (one sentence: what one row is), key (list of columns),
  columns (list of {name, type, description}), rows (int), date_min, date_max (ISO dates or null),
  sources (list of {name, url, fetched_at, sha256, license}), built_at (UTC ISO), build_script.
- Dates are timezone-naive dates (YYYY-MM-DD) unless the column name ends in _at (UTC timestamp).
- Never fill gaps; leave missing values missing.
- Print the row count and date range at the end.
