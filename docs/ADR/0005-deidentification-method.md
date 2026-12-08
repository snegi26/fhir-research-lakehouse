# ADR 0005: De-identification method

- Status: accepted
- Date: 2026-12-08

## Decision

- Keyed pseudonyms with HMAC-SHA256 for patient ids **and all resource ids**. Synthea resource ids
  start with the first 18 characters of the patient UUID, so keeping original encounter or observation
  ids would let anyone link research rows back to the patient.
- Per-patient date shift in [-180, +180] days (never 0), derived from the key and stored only in
  `restricted.patient_map`; intervals within a patient are preserved, so length of stay and the 30-day
  window are unchanged.
- Birth dates are not released; ages top-coded at 90; age bands.
- Region code from the postal code's first letter (Ontario FSA regions), not the 3-character FSA: with
  1,000 patients spread over hundreds of FSAs, keeping the FSA would force suppression of most records.
- k-anonymity (k = 5) on (age band, sex, region) by local suppression in the order region, age band, sex,
  then removal of rows still in small classes.
- Without `FRL_PSEUDONYM_KEY`, a local key is generated into `data/state/pseudonym.key` (mode 600,
  gitignored) so `make all` works from a clean clone.

## Consequences

Coded data is still identifiable for the key holder, so a real extract would go through REB review
(see GOVERNANCE.md). Changing these rules needs sign-off (spec section 8).
