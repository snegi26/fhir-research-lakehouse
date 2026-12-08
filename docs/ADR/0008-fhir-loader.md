# ADR 0008: Transaction-bundle loader with resumable state

- Status: accepted
- Date: 2026-12-08

## Decision

- POST each Synthea transaction bundle to the server base. Order: hospital bundle, practitioner bundle
  (sequentially), then patient bundles with bounded concurrency (default 4). Patient bundles reference
  providers through conditional references (`Practitioner?identifier=...`).
- Retry 429/5xx and transport errors with exponential backoff and jitter (max 5 retries). Transactions
  are atomic in HAPI, so a retried bundle is either fully applied or not at all.
- Patient bundles use plain POST, so reloading would duplicate data. `data/state/load_state.jsonl`
  records each loaded bundle with its sha256, and reruns skip them. If the server is empty but the state
  file is not (database volume removed), the state is reset.
- Reconciliation compares `_summary=count` per type with counts parsed from the bundles (conditional
  creates counted once per condition) and writes `reports/load_reconciliation.csv`.

## Consequences

`make down` deletes the database volume and the state file together.
