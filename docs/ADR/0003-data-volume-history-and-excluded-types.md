# ADR 0003: 10 years of history and excluded billing/notes resource types

- Status: accepted (decided by the project owner, 2026-12-08)
- Date: 2026-12-08

## Context

The spec asked for `exporter.years_of_history=0` (full lifetime), 1,000 patients, and a full M1 to M6
run in under 45 minutes. Measured on a 4-core, 16 GB machine:

- Full history produced about 8,000 FHIR resources per patient; Claim, ExplanationOfBenefit and
  DocumentReference were about 40% of them, and the NDJSON was about 16 GB per 1,000 patients.
- HAPI FHIR (JPA, Postgres) loaded about 730 resources per second, so loading 1,000 full-history patients
  would take 1.5 to 2.5 hours.

## Options

1. Full history in the lakehouse, only a patient subset in HAPI.
2. 10 years of history (Synthea's default), all patients in HAPI.
3. Spec as written; relax the 45-minute budget.

## Decision

Option 2, chosen by the project owner:

- `exporter.years_of_history = 10`.
- `exporter.fhir.excluded_resources = Claim, ExplanationOfBenefit, DocumentReference, Provenance,
  ImagingStudy, SupplyDelivery`: not used downstream (data minimization).

Result: about 700 resources per patient, about 800 MB of NDJSON, and a HAPI load of roughly 15 to 20
minutes for 1,000 patients. A clean `make all` (M1 to M6 plus the report) took 24.5 minutes on the
4-core machine.

## Consequences

- Older encounters are dropped by Synthea (it keeps some older records tied to active conditions). The
  readmission cohort therefore starts one year inside the history window so 12-month look-back features
  are complete.
- Billing and clinical-note resources are not available for analysis.
