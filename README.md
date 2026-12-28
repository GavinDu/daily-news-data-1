# data-lake

Analysis-ready tables built from public sources, for research with the RFA.
Each table is one Parquet file in `lake/` (zstd), with a catalog entry in
`lake/catalog/<table>.json` giving its grain, key, columns, row count, date
range, and every source with its URL, download time, sha256 and license.

Gaps in the sources are left as gaps; nothing is filled in.

## Tables

| Table | Grain | Rows | Dates | Source |
|---|---|---:|---|---|
| news_snapshots | one news file | 1,006 | files generated 2026-11-02 .. 2026-12-28 | this repo, `main` |
| news_events | one story in one file | 9,820 | 2025-12-12 .. 2026-12-27 | this repo, `main` |
| news_event_entities | one ticker or name tagged on a story | 5,034 | same | this repo, `main` |
| gdelt_tone_daily | country, day | 50,316 | 2017-01-01 .. 2026-12-23 | GDELT DOC 2.0 |
| uncertainty_daily | index, day | 81,031 | 1985-01-01 .. 2026-12-25 | EPU, EMV, GPR, TPU |
| fomc_events | FOMC event | 281 | 1994-02-04 .. 2026-12-09 | SF Fed USMPD |
| fomc_mps | event, kind | 835 | 1994-02-04 .. 2026-12-09 | SF Fed surprises |
| firm_tpu_quarterly | firm, quarter | 119,953 | 2005Q1 .. 2019Q2 | Caldara et al. |
| retail_release_dates | release day | 865 | 1953-09-02 .. 2027-12-15 | U.S. Census |
| prices_daily | symbol, day | 231,186 | 1985-01-02 .. 2026-12-28 | Yahoo Finance |

Notes:

- A story can appear in several news files. In `news_events`, `first_seen` marks
  the earliest copy of each `dedup_key`; filter on it to count each story once.
- In `news_event_entities`, the column `ticker` holds the tags as the news files
  give them. Most are tickers, but some are names such as `BRENT CRUDE` or
  `S&P 500`.
- GDELT has no data from 2025-06-15 to 2025-07-01 in any country, and its
  article counts fall sharply after October 2026.
- Retail release dates marked `delayed_shutdown` were delayed by a federal
  funding lapse; their reference month is left empty because the lag was one
  to two months.

`prices_daily` holds daily Yahoo Finance prices (231,186 rows, 174 symbols,
1985-01-02 .. 2026-12-28), one row per symbol and day, built by
`build/prices_daily.py`. Yahoo's terms allow personal use only, so check them
before reusing this table.

## Rebuilding

```
python -m venv .venv && .venv/bin/pip install -r requirements.txt
git clone --branch main https://github.com/GavinDu/daily-news-data-1.git raw/daily-news-data-1
.venv/bin/python build/news_events.py
```

The other scripts read the downloaded source files from
`~/projects/cause-inputs/2026-12-26` and `~/projects/rfa-sim-runs`; set
`RFA_CAUSE_INPUTS` and `RFA_SIM_RUNS` to point elsewhere.

## Local analysis layer

`build/local_layer.py` builds, under the ignored `local/` folder:

- `lake.duckdb`: one view per table, plus `news_unique` and a `catalog` table.
- `lancedb/`: a searchable index of unique stories (512-dimension hashed word
  vectors; the settings are in `lancedb_vectorizer.json`).
- `news_graph.graphml`: a networkx graph linking stories, tags, event types and
  publishers, with tag-to-tag weights counting the stories that mention both.
