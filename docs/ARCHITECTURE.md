# Architecture

Synthetic FHIR R4 data flows from Synthea into a FHIR server (interoperability) and, in parallel, into a
Delta lakehouse (analytics). A de-identification step creates the research zone, which feeds the RDF/SPARQL
and ML milestones. All data is synthetic.

```mermaid
flowchart LR
  subgraph M1["M1 generate"]
    S["Synthea 4.0.0<br/>Ontario overlay<br/>seed + reference date"]
    B["Transaction bundles<br/>data/raw/bundles"]
    N["Bulk NDJSON<br/>data/raw/bulk"]
    S --> B
    S --> N
  end

  subgraph M2["M2 load (interoperability)"]
    H["HAPI FHIR R4 8.4<br/>Postgres 16"]
    R["Reconciliation CSV<br/>interop tests<br/>$export, Turtle"]
    H --> R
  end
  B -- "hospital, practitioner,<br/>then patient bundles" --> H

  subgraph RZ["Restricted zone: data/lakehouse/restricted"]
    BR["bronze.*<br/>Pathling-encoded resources"]
    SI["silver.*_v<br/>SQL on FHIR ViewDefinitions"]
    GO["gold.encounter_episode<br/>gold.readmission_cohort<br/>gold.visit, patient_visit_summary<br/>gold._lineage"]
    MAP["restricted.patient_map<br/>pseudonyms, date shifts<br/>extract audit log"]
    BR --> SI --> GO
  end
  N -- "M3 Pathling" --> BR

  DQ["dq_report.json<br/>DATA_DICTIONARY.md"]
  SI --> DQ
  GO --> DQ

  subgraph RES["Research zone: data/lakehouse/research"]
    RS["research.patient, encounter, condition,<br/>observation_*, medication_request, procedure,<br/>readmission_cohort,<br/>visit, patient_visit_summary"]
  end
  SI -- "M4 deid:<br/>HMAC ids, date shift,<br/>k-anonymity" --> RS
  GO -- "M4 deid" --> RS
  SI -.-> MAP

  subgraph M5["M5 semantic"]
    J["FHIR JSON subset<br/>(50 patients)"]
    T["Turtle via HAPI RDF parser<br/>(Java CLI)"]
    Q["Oxigraph + 5 SPARQL queries"]
    J --> T --> Q
  end
  RS --> J

  subgraph M6["M6 ML"]
    ML["Logistic regression, HistGradientBoosting,<br/>LACE comparator"]
    MF["MLflow file store<br/>ml_eval.json, MODEL_CARD.md"]
    ML --> MF
  end
  RS --> ML

  REP["reports/index.html"]
  R --> REP
  DQ --> REP
  Q --> REP
  MF --> REP
```

## Components

| Layer | Technology | Code |
|---|---|---|
| Generation | Synthea 4.0.0 jar, `synthea-international/ca` overlay | `src/frl/generate.py`, `config/synthea.properties` |
| FHIR server | HAPI FHIR JPA 8.4.0 (R4), Postgres 16 | `docker-compose.yml`, `src/frl/load_fhir.py`, `src/frl/bulk_export.py` |
| Lakehouse | Spark 4.0, Pathling 10, Delta 4.0 | `src/frl/spark.py`, `src/frl/transform.py`, `views/*.json` |
| Data quality | SQL rules with blocking flags | `src/frl/dq.py` |
| De-identification | HMAC-SHA256, date shifting, k-anonymity | `src/frl/deid.py` |
| Semantic | HAPI RDF parser (Java), Oxigraph, SPARQL 1.1 | `src/frl/rdf_export/`, `src/frl/rdf.py`, `src/frl/sparql/*.rq` |
| ML | scikit-learn, MLflow (file store) | `src/frl/ml/` |
| Reporting | Jinja2 static HTML | `src/frl/report.py` |
| Orchestration | Makefile, `frl` CLI, structlog JSON logs (one run ID) | `Makefile`, `src/frl/cli.py`, `src/frl/log.py` |

## Run identity and lineage

`make` exports one `FRL_RUN_ID` for every step of a run. Each step writes JSON logs to
`logs/<run_id>.jsonl`; `gold._lineage` records, per output table, the run ID, inputs (with file hashes
for NDJSON), the ViewDefinition version and hash, and the row count. `data/manifest.json` collects seeds,
versions, counts and hashes from each step.

## Decisions

See [docs/ADR](ADR/) for the reasoning behind each significant choice.
