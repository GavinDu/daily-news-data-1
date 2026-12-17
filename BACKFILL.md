# News backfill progress

Spec: `docs/NEWS_BACKFILL.md` in GavinDu/reflexive-financial-analyst-public (PR #126).
Weekdays needed: 242 (2025-12-12 to 2026-12-14, per backfill-dates.json).

## Status: complete (2026-12-16)

All 242 required weekdays have `backfill: true` snapshots:

| Pass | Snapshots | Events | Producer |
|---|---|---|---|
| Finance (GDELT GKG) | 241 (2025-12-15..2026-12-14) + 2025-12-12 producer file | 3,615 + 1 | `gdelt-gkg-backfill` |
| General + breaking (GDELT GKG) | 242 | 3,630 | `gdelt-gkg-backfill-general` |
| Google News RSS (producer) | per-day | — | `google-news-rss` |
| Reuters/Unusual Whales (producer) | per-day | — | `gpt` |

Finance pass: PR #3 (2025-12-15..19) + PR #4 (remaining 236 days), merged 2026-12-16.
General/breaking pass: one additional snapshot per day
(`market_news_contract_gdelt_general_<date>_<generated>.json`, 15 events/day),
ranked by cross-outlet headline coverage (breaking proxy) over ~110 allowlisted
general publishers, deduplicated against each day's existing snapshots;
sports/entertainment/lifestyle/opinion excluded.

Source decision (2026-12-16, Gavin): hybrid — GDELT GKG is the committed archive;
Massive (ex-Polygon) only for private local enrichment if a key is obtained,
never committed (personal-use redistribution terms).

Pipelines: `tools/backfill_gkg.py` (finance) and `tools/backfill_general.py`
(general/breaking; imports backfill_gkg). GDELT GKG raw archive, 2-hourly
sampled 15-minute files, allowlisted publishers, precise publication
timestamps, headline/GKG-only scoring without subsequent market outcomes,
status `partial_not_final`, `generated_at` = real collection time.

Validation (2026-12-16): every GDELT file passes `schemas/news-event.schema.json`;
merged archive loads through the PR #126 reader
(`NewsSnapshotDirectoryProvider`): 724 snapshots / 9,172 records with producer
`gpt` files set aside (see known issue).

Known issue (producer, not GDELT files): producer `market_news_contract_gpt_*`
snapshots reuse filenames across days (6 duplicate basename sets as of
2026-12-16) and at least one uses `event_type: "fx"` outside the schema enum;
the reader rejects the tree until those are renamed/fixed. Gavin decided
2026-12-16 to leave this to the producer.

Land changes via feature branch + PR, never direct to main.
