# ADR 0007: Readmission cohort definition

- Status: accepted
- Date: 2026-12-08

## Decision

- **Episode:** consecutive `IMP` encounters of a patient, merged when one starts within 6 hours of the
  previous end. Synthea writes ICU transfers and ward admissions as separate encounters.
- **Index:** adult (18+) episode, discharged alive, admitted at least one year after the start of the
  exported history, with 30 days of follow-up before the simulation end.
- **Label:** an unplanned inpatient episode starting within 30 days after discharge.
- **Planned admissions:** Synthea has no planned flag. Following the CMS planned-readmission logic as
  far as Synthea's encounter types allow: transplant, oncology/chemotherapy and rehabilitation are
  always planned; non-urgent and follow-up admissions are planned
  (`config/codelists/planned_admission_snomed.csv`).
- **Excluded:** deaths within 30 days without readmission (outcome unobservable).
- **Comparator:** the LACE index, computable from available fields (L = length of stay; A = an
  emergency encounter starting within 24 hours before admission; C = Charlson score from the SNOMED CT
  list; E = emergency visits in the prior 182 days).
- **Active medications:** Synthea's MedicationRequests have no end date and their `status` reflects the
  end of the simulation (leakage), so "active" is approximated by distinct RxNorm codes ordered in the
  365 days before discharge.

## Consequences

Each feature group records the latest source timestamp it used; a blocking DQ rule and
`tests/test_no_leakage.py` fail the build if any is after discharge.
