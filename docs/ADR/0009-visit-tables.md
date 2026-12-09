# ADR 0009: Visit-level gold and research tables

- Status: accepted
- Date: 2026-12-09

## Context

Encounters (patient visits) were only used inside the readmission cohort. Researchers asking about
utilization (how often patients are seen, in which setting, whether acute visits are followed up)
had to rebuild that logic from `silver.encounter_v` each time.

Measured on a 55-patient Synthea run: every Encounter has exactly one participant (the primary
performer, a Practitioner), zero or one `reasonCode`, and no `location`.

## Decision

- **`silver.encounter_v` 1.1.0** adds `reason_display` and `practitioner_id`. No location column:
  Synthea never populates `Encounter.location`.
- **`gold.visit`**: one row per encounter with a class label, duration, age at visit, counts of the
  conditions, procedures, medication orders, lab results and vital signs recorded at that encounter,
  and, for `IMP` and `EMER` visits, the first `AMB` or `VR` visit starting at or after the visit's end
  (`days_to_ambulatory_followup`).
- **`gold.patient_visit_summary`**: one row per patient and calendar year with visits by class, total
  hours, visits with a diagnosis, and inpatient/emergency visits followed up within 7 and 30 days.
- **Research zone**: `research.visit` is `gold.visit` with keyed pseudonyms, per-patient date shifts and
  `age_at_visit` top-coded at 90; `practitioner_id` and `service_provider_id` are dropped (existing
  rule for provider references, GOVERNANCE.md section 5). `research.patient_visit_summary` is
  recomputed from `research.visit`, not copied from gold: gold's calendar years would partly undo the
  date shift.

## Consequences

- Follow-up is censored at the simulation end, so visits near the reference date show fewer follow-ups.
- Follow-up is measured per inpatient encounter, not per merged episode (`gold.encounter_episode`).
- Research-zone year totals differ slightly from gold because shifted visits can cross a year boundary.
- New blocking DQ rules: one visit per encounter, non-negative durations and follow-up delays, and the
  summary reconciling with `gold.visit`.
