# Mini Clinical Data Platform
(Built for the Dumroo Hackathon, Problem Statement 3.)

Demo on : https://mini-clinical-data-platform.onrender.com/

A reproducible, privacy-first clinical data pipeline and aggregate-only Query API built with **Python**, **DuckDB**, and **FastAPI**. It transforms four raw synthetic CSV files into a clean, pseudonymized research store (`clean_research.duckdb`) and answers cohort questions without ever exposing individual patient records.

> **Data Source:** Coherent Data Set, MITRE (CC BY 4.0). Raw CSV data files are **not** included in this repository.

## Research Question Answered

> *How many patients aged 18 or over when they started metformin, with type 2 diabetes, had at least one HbA1c above 5.7% after their first metformin date?*

On the Coherent Data Set (`3,539` patients), the pipeline returns **`66` distinct patients** (using strict `> 5.7%` and strictly a later calendar day than the earliest metformin `START` date). The result is identical with and without per-patient date shifting.

## Architecture

```text
Raw CSVs (patients, conditions, medications, observations)
        │
        ▼  pipeline/ingest.py     (load all columns as text + row_num)
        ▼  pipeline/transform.py  (validate, dedupe, normalize, audit log)
        ▼  pipeline/privacy.py    (HMAC-SHA256 UIDs, allowlist, date shifting)
        ▼  pipeline/verify.py     (row reconciliation + PII leak canary)
        │
        ├── output/clean_research.duckdb   (pseudonymized research store)
        ├── output/rejection_log.csv       (rejected rows + reasons, no PII)
        └── output/counts.json             (summary metrics + canary status)
                │
                ▼  api.py + pipeline/queries.py  (read-only, k ≥ 10 enforced)
                └── static/index.html            (interactive web explorer)
```

## Setup

Python 3.11+ recommended.

```bash
git clone https://github.com/Guigor020/Mini_Clinical_Data_Platform.git
cd Mini_Clinical_Data_Platform
python -m venv .venv

# Windows PowerShell
.venv\Scripts\Activate.ps1
# macOS / Linux
source .venv/bin/activate

pip install -r requirements.txt
```

## Run the Pipeline (One Command)

Download and unzip the four CSV files (`patients.csv`, `conditions.csv`, `medications.csv`, `observations.csv`) into a local folder, then run:

```bash
python -m Pipeline.run --data-dir ./coherent-clinical-data-csv --out-dir ./output
```

Optional flags and environment variables:
* `--no-date-shift` — disable per-patient date shifting (enabled by default).
* `--staging-db internal_staging.duckdb` — retain the internal staging DB for local inspection (by default it lives in a temporary directory and is deleted immediately after the run).
* `PIPELINE_SALT` (env var, optional) — secret key for stable `HMAC-SHA256` pseudonyms across runs.

Expected output on the Coherent Data Set:

| Metric | Value |
| :--- | ---: |
| Raw rows (`4` files) | `1,891,032` |
| Clean rows | `1,889,713` |
| Rejected rows | `1,319` |
| Research question count | `66` |
| PII leak canary | `PASS` |

## Run Automated Bad-Input & Privacy Tests

No raw dataset is required. The test suite builds a self-contained synthetic mini-dataset (`59` rows with `6` injected bad inputs: `STOP_BEFORE_START`, `EXACT_DUPLICATE`, `WRONG_UNIT`, `INVALID_DATE`, `UNKNOWN_PATIENT`, `INVALID_NUMERIC_VALUE`), tests HbA1c `mmol/mol` → `%` conversion, checks date-shift invariance, verifies the `k = 10` API boundary (including `0`-patient suppression), and verifies SQL injection rejection.

```bash
pytest -v
```

*(If `pytest` does not add the project root automatically on your system, run `python -m pytest -v`.)*

## Launch the Query API & Web Explorer

```bash
uvicorn api:app --reload
```

* Web Explorer: `http://127.0.0.1:8000`
* Interactive Swagger docs: `http://127.0.0.1:8000/docs`

### Endpoints

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/health` | Service status, DB presence, and active `k` threshold |
| `GET` | `/audit` | Non-identifying pipeline summary (`counts.json`) |
| `GET` | `/research-question` | Challenge cohort count (computed live on `clean_research.duckdb`) |
| `GET` | `/count/condition?code=44054006` | Distinct patients matching a SNOMED code |
| `GET` | `/count/drug?name=metformin` | Distinct patients prescribed a generic drug |
| `GET` | `/count/lab?loinc=4548-4&op=>&value=5.7&units=%25` | Distinct patients matching a lab filter |
| `POST` | `/count/cohort` | Combined cohort query (diagnosis, drug, min age, lab, after-drug) |

Any count `< 10` (including `0`) returns **`HTTP 403`** with `{"suppressed": true, "count": null}`.

Optional environment variables for deployment: `CLEAN_DB_PATH` (default `output/clean_research.duckdb`) and `COUNTS_JSON_PATH` (default `output/counts.json`).

## Repository Structure

```text
pipeline/
  __init__.py
  ingest.py        # Raw CSV loading as text with row numbers
  transform.py     # Validation cascade, deduplication, normalization, audit
  privacy.py       # Allowlist export, HMAC-SHA256 UIDs, date shifting
  queries.py       # Parameterized cohort query builder + k=10 threshold
  verify.py        # Row reconciliation + PII leak canary
  run.py           # Single-command CLI orchestrator
api.py             # Read-only FastAPI Query API
static/index.html  # Web explorer (zero external CDN or API keys)
tests/
  test_bad_inputs.py
DESIGN.md          # One-page design, blank-field audit, limits & AI log
pytest.ini
requirements.txt
.gitignore
```

