# ADR 0002: Synthea 4.0.0 with the Ontario overlay on the classpath

- Status: accepted
- Date: 2026-12-08

## Context

The spec asks for the Canadian config from `synthea-international` (Ontario), with a fallback to US
demographics if it fails on the pinned Synthea release, and no more than one attempt at patching.

## Decision

- Pin the Synthea `v4.0.0` release jar (`synthea-with-dependencies.jar`, sha256 in `config/settings.yaml`).
- Pin `synthea-international` to commit `9f8221ed841595bd66af9695052ff6941ceb6a7c`; copy
  `ca/src/main/resources` to `synthea/overlay-ca/` **without** its `synthea.properties`, and put that
  directory ahead of the jar on the classpath. The overlay's geography, provider and payer files shadow
  the jar's US files; the jar's own, newer default properties still load. The CA-specific property keys
  are in `config/synthea.properties`.
- This worked first time with Synthea 4.0.0, so no patching and no fallback was needed. The fallback
  code path (US demographics, Massachusetts) remains and records `location.fallback` and the reason in
  `data/manifest.json`.
- Determinism: `-s` (seed), `-cs` (clinician seed), `-r` (reference date, `20260101`) **and** `-e` (end
  date, set to the same value). Without `-r` Synthea uses today's date for ages. Without `-e` the
  simulation runs up to the wall clock, so each run adds whatever happened between the reference date
  and the moment it ran, and encounters still open at that moment get the wall-clock time as their end.
- Two runs with identical settings: transaction bundles (`data/raw/bundles`) and bulk NDJSON
  (`data/raw/bulk`). M1 fails if their patient id sets differ.
- Single-threaded generation (`synthea.threads: 1`). With 4 threads, two runs with the same seeds and
  dates had the same resources but in a different line order, and one CarePlan listed its activities in
  a different order. With 1 thread the files are byte-identical. The bundle and bulk exports run as two
  concurrent processes to recover the wall-clock time. The manifest's file hashes are the check: two
  runs of `make generate` must produce the same `sha256` values.

## Consequences

Synthea's provider and bulk files carry a timestamp in their names and repeat providers; M1 normalizes
them to `<Type>.ndjson` and de-duplicates by id so Pathling can read them.
