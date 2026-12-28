# Mini Clinical Data Platform — Design, Limits & AI Log

## 1. Architecture & Key Decisions
The platform separates raw ingestion from research access using two DuckDB stores:
* **Ephemeral staging (`internal_staging.duckdb`):** `ingest.py` reads all four CSVs as raw `VARCHAR` plus a `row_num` index so malformed dates, missing values, or leading zeros never fail silently or get altered on load. `transform.py` evaluates a single `CASE WHEN` cascade per table so every bad row receives at most one reason in `rejection_log` (no double counting). By default, staging runs inside a temporary directory and is deleted at the end of the run.
* **Clean research store (`output/clean_research.duckdb`):** `privacy.py` copies only an explicit **allowlist** of non-identifying columns. Direct identifiers (`Id`, `SSN`, `DRIVERS`, `PASSPORT`, names, addresses, ZIP, coordinates, encounter/payer IDs) are excluded structurally. Each patient `Id` is replaced with a stable `PT-<16-hex>` token computed via `HMAC-SHA256` using an external `PIPELINE_SALT` (or a fresh per-run random salt). The `id_map` table stays strictly inside staging.
* **Date shifting (optional bonus):** Each patient receives a deterministic non-zero offset in `[-365, -1] ∪ [1, 365]` days applied identically across all four tables. Calendar dates are obscured while relative intervals (age at first prescription, labs strictly after treatment start) remain exact.

## 2. Normalization Rules & Data Reconciliation
Total input rows: **`1,891,032`** = **`1,889,713` clean** + **`1,319` rejected** (`0.070%`).

| File | Rule / Action | Rows Affected | Rationale |
| :--- | :--- | ---: | :--- |
| `patients.csv` | Exact/ID dedup & birthdate validation | `0` rejected | All `3,539` rows valid (`PASSPORT` length varies 7–10 chars due to unpadded random ints; excluded by allowlist). |
| `conditions.csv` | `TIMESTAMP_TO_DATE` | `0` normalized | Dates are already plain `YYYY-MM-DD`; validated and FK-checked against `stg_patients`. |
| `medications.csv` | `STOP_BEFORE_START` | `70` rejected | Prescription stop date precedes start date. |
| `medications.csv` | `TIMESTAMP_TO_DATE` | `371,140` normalized | Truncated to calendar date as written (no timezone shift). |
| `medications.csv` | `BRAND_TAG_STRIPPED` | `63,828` normalized | Strips bracketed brands (`[Epogen]`) and dose text to derive lowercase generic names (`metformin`, etc.). |
| `observations.csv` | `EXACT_DUPLICATE` | `1,249` rejected | Exact full-row duplicates (177 repeated 7-test panels + 8 Creatinine + 1 HbA1c + 1 Pain score; independently verified via `pandas.duplicated()`). |
| `observations.csv` | `TIMESTAMP_TO_DATE` | `1,479,160` normalized | Preserves calendar date as written. |
| `observations.csv` | `UNIT_LABEL_HARMONIZED` | `27,443` normalized | Aligns duplicate unit strings for the same LOINC code without changing numeric values. |
| `observations.csv` | `UNIT_CONVERTED_HBA1C_MMOL_MOL` | `0` normalized | Converts `mmol/mol` → NGSP `%` (`0.09148 * val + 2.152`); exercised by `pytest`. |

### Blank Fields Handling (Raw Input Audit)
No required keys, codes, event dates, or measurement values are blank (`Id`, `BIRTHDATE`, `PATIENT`, `CODE`, `DESCRIPTION`, `START`, `DATE`, `VALUE`, `TYPE`). All blanks occur in optional clinical fields or excluded PII/metadata columns (`0` rows rejected for blanks):

| File | Column | Blank Rows (% of file) | Meaning | Pipeline Action |
| :--- | :--- | ---: | :--- | :--- |
| `patients.csv` (`3,539`) | `DEATHDATE` | `2,000` (`56.5%`) | Living patients (`1,539` deceased) | Kept as `NULL` (only non-blank invalid dates rejected) |
| `patients.csv` (`3,539`) | `DRIVERS` | `55` (`1.6%`) | No driver's license on record | Dropped by `privacy.py` allowlist |
| `patients.csv` (`3,539`) | `PASSPORT` | `104` (`2.9%`) | Younger patients (`1–20` yrs) with no passport | Dropped by `privacy.py` allowlist |
| `patients.csv` (`3,539`) | `PREFIX` / `SUFFIX` / `MAIDEN` / `MARITAL` / `ZIP` | `60` (`1.7%`) / `3,477` (`98.2%`) / `2,424` (`68.5%`) / `292` (`8.3%`) / `1,660` (`46.9%`) | Optional demographic/PII fields | Dropped by `privacy.py` allowlist |
| `conditions.csv` (`35,874`) | `STOP` | `22,007` (`61.3%`) | Ongoing / unresolved diagnoses | Kept as `NULL` |
| `medications.csv` (`371,210`) | `STOP` | `11,819` (`3.2%`) | Active / open-ended prescriptions | Kept as `NULL` |
| `medications.csv` (`371,210`) | `REASONCODE` | `83,270` (`22.4%`) | Unspecified prescription indication | Kept as `NULL`/blank in `stg_medications` and `clean_research.duckdb` |
| `medications.csv` (`371,210`) | `REASONDESCRIPTION` | `83,270` (`22.4%`) | Unspecified indication text | Dropped by allowlist (`reason_code` retained) |
| `observations.csv` (`1,480,409`) | `ENCOUNTER` | `69,531` (`4.7%`) | Observation without encounter ID | Dropped by allowlist |
| `observations.csv` (`1,480,409`) | `UNITS` | `51,831` (`3.5%`) | Unitless/non-numeric observations | Preserved as blank/`NULL`; unit check is strict for HbA1c (`4548-4`) |

**Research question result:** **`66` patients** (from `3,539` total → `382` Diabetes `44054006` → `215` adult T2D on metformin, ages `22–56` → `206` with HbA1c strictly after first metformin date → **`66` (`32.0%` of 206; `30.7%` of 215; `1.9%` of 3,539)** with HbA1c `> 5.7%`, max range `5.8%–9.6%`, median `6.1%`; `140` always `<= 5.7%`; `6` with no HbA1c ever; `3` with `> 5.7%` only on the same day). Boundary checks confirmed `>= 5.7%` yields `68` and including same-day tests yields `70`. Both shifted and unshifted stores return **`66`**.

## 3. Original Feature: Automated PII Leak Canary & Audit Verification
`pipeline/verify.py` enforces two automated gates after every run: (1) strict row reconciliation (`raw == clean + rejected` and `stg == clean`), and (2) a **PII Leak Canary** that scans every column name and text value in `clean_research.duckdb` against `raw_patients` PII (`Id`, `SSN`, `DRIVERS`, `PASSPORT`, `ADDRESS`, `FIRST`, `LAST`, `MAIDEN`), plus checks `rejection_log.csv` and `counts.json` for direct identifiers—without ever printing a leaked value if triggered. The idea came from defense-in-depth engineering: an allowlist prevents mistakes today, and the canary prevents regressions during future changes. As a lightweight usability extra, `static/index.html` also includes a deterministic keyword-based question finder (no LLM, no API key).

## 4. Defending Against Multi-Query Re-Identification (Differencing Attacks)
Suppressing single counts `< 10` does **not** stop an attacker who asks `Query A: Diabetes` (`382`) and `Query B: Diabetes AND NOT Cystic Fibrosis` (`381`), then computes `382 - 381 = 1`. In production, I would layer five defenses:
1. **Per-user privacy budget (Differential Privacy / Laplace noise):** Add calibrated noise to counts and track cumulative $\varepsilon$ per analyst account; lock queries once the budget is exhausted.
2. **Minimum set difference & query auditing:** Log every query's filter signature per session/user and reject complementary or near-duplicate queries whose patient-set difference is `< 10` (evaluated server-side without returning IDs).
3. **Output rounding & suppression of `0`:** Already suppress `0` (so absence cannot be confirmed); in production also round large counts to multiples of `5` or `10` using sticky rounding so repeated queries return consistent perturbed values.
4. **Canonical binning & query restriction:** Disallow arbitrary fine-grained thresholds (e.g., `HbA1c > 7.12` vs `> 7.13`) by snapping thresholds to pre-approved clinical bands (`< 5.7`, `5.7–6.4`, `≥ 6.5`).
5. **Authentication, rate limiting, and governance:** Require authenticated researcher sessions, throttle rapid sequential probing, and audit anomalous narrowing patterns.

## 5. Limits & What Was Left Out
* **No session-level multi-query differencing engine:** Explicitly out of scope for coding; documented above.
* **No authentication / TLS / persistent secret manager:** Acceptable for a local/synthetic demo; production requires OAuth/OIDC, HTTPS, rate limiting, and KMS-managed `PIPELINE_SALT`.
* **1 medication row after death date:** Kept during EDA rather than auto-rejected, as it may reflect a UTC midnight offset and is not any patient's first metformin date (does not affect `66`).
* **Free-text observations & non-HbA1c unit conversions:** Text observations (`obs_type='text'`) are preserved unparsed; only HbA1c has active `mmol/mol → %` conversion because the research query targets HbA1c.
* **Date shifting vs. temporal drift:** Shifting ±365 days preserves patient-level intervals, not seasonal/calendar-year epidemiology.
* **Guided Question Finder scope:** Uses fixed keyword rules for common conditions/drugs/labs in this dataset rather than an LLM, prioritizing determinism and zero API keys. Unsupported words (e.g., city or gender) are ignored when other keywords match, so analysts should rely on the displayed mapping line or structured filters.

## 6. AI Log
* **What I used AI for:** Designing the modular DuckDB ETL architecture, drafting SQL validation cascades and regexes for generic drug extraction, structuring the FastAPI endpoints, `pytest` bad-input fixtures, and `static/index.html`, and reviewing documentation wording.
* **What it got wrong / needed fixing:**
  * Initially kept the challenge SQL hardcoded inside `pipeline/run.py`; I questioned this and refactored it into a shared parameterized module (`pipeline/queries.py`) reused by both `run.py` and `api.py`.
  * The first web UI draft was in French, exposed raw SNOMED/LOINC codes without labels, and had a CSS alignment bug putting the inline checkbox above its label; I rebuilt it in English with labeled dropdowns, plain-English rule explanations, and a deterministic keyword matcher.
  * Initial exploratory masking in `pandas` without `keep_default_na=False` turned `104` blank `PASSPORT` cells into `"aaa"` (`NaN → "nan"`). Re-reading as strict strings confirmed they were simply missing values for patients aged `1–20`.
  * During cross-checking, an earlier notebook run showed `579` observation duplicates vs `1,249` from the pipeline; I re-ran an independent `pandas.read_csv(..., dtype=str, keep_default_na=False)` check on the full `1,480,409`-row file and confirmed **`1,249`** (`2,498` rows with `keep=False`).
* **What I changed / rejected:** Rejected adding an LLM natural-language interface (would require an external API key and weaken determinism/safety), kept `id_map` and raw staging isolated from `clean_research.duckdb`, and verified DuckDB file-locking constraints when inspecting staging via VS Code. 