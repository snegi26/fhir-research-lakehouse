# ADR 0006: FHIR RDF with the HAPI library CLI, not the server

- Status: accepted
- Date: 2026-12-08

## Context

The spec says to try the HAPI server's Turtle output first and use a library CLI only if the image
lacks it.

## Findings

The pinned image (`hapiproject/hapi:v8.4.0-2`) does serve Turtle (`_format=ttl`,
`Accept: application/fhir+turtle`); `tests/test_interop.py::test_server_turtle_output_parses` checks it.

## Decision

Use the Java CLI (`src/frl/rdf_export`, HAPI FHIR 8.4.0 `IParser` from `newRDFParser()`, Jena 5.5)
for the M5 subset anyway. The subset is re-serialized from the de-identified research zone; the HAPI
server holds identifiable data, and writing research resources into it (the only way to have the server
render them) would mix the zones. The CLI runs offline and uses the same HAPI version as the server.

## Consequences

- HAPI's R4 Turtle encodes references as strings (`fhir:Reference.reference [ fhir:value "Patient/x" ]`),
  not `fhir:link` IRIs, so the SPARQL queries build IRIs with `IRI(CONCAT(base, ref))` to join.
- ShEx validation is not done: the HAPI library has no ShEx validator and the Python options
  (PyShEx) are unmaintained. Next step: validate a sample with the FHIR R4 ShEx schema in a JVM ShEx
  validator such as `shex-java`.
