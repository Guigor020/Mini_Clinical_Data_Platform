import duckdb


def init_audit_tables(con: duckdb.DuckDBPyConnection) -> None:
    """Crée les deux tables d'audit (vierges à chaque exécution)."""
    con.execute("""
        CREATE OR REPLACE TABLE rejection_log (
            source_file VARCHAR,
            row_num BIGINT,
            rule_code VARCHAR,
            reason VARCHAR,
            detail VARCHAR
        )
    """)
    con.execute("""
        CREATE OR REPLACE TABLE rule_counts (
            source_file VARCHAR,
            rule_code VARCHAR,
            action VARCHAR,       -- 'REJECTED' ou 'NORMALIZED'
            rows_affected BIGINT
        )
    """)


def _log_rule(con: duckdb.DuckDBPyConnection, source_file: str, rule_code: str, action: str, count: int) -> None:
    con.execute(
        "INSERT INTO rule_counts VALUES (?, ?, ?, ?)",
        [source_file, rule_code, action, int(count)],
    )


def _all_raw_cols(con: duckdb.DuckDBPyConnection, table: str) -> str:
    """Récupère toutes les colonnes CSV (sauf row_num) pour détecter les doublons exacts."""
    cols = [
        f'"{r[0]}"'
        for r in con.execute(f"DESCRIBE {table}").fetchall()
        if r[0] != "row_num"
    ]
    return ", ".join(cols)


def _record_rejections(con: duckdb.DuckDBPyConnection, source_file: str, temp_table: str, detail_expr: str) -> None:
    """Envoie les lignes rejetées vers rejection_log (sans PII) et compte chaque règle."""
    con.execute(f"""
        INSERT INTO rejection_log
        SELECT
            ?,
            row_num,
            reject_reason,
            'Failed validation rule: ' || reject_reason,
            {detail_expr}
        FROM {temp_table}
        WHERE reject_reason IS NOT NULL
    """, [source_file])

    for rule_code, cnt in con.execute(f"""
        SELECT reject_reason, COUNT(*)
        FROM {temp_table}
        WHERE reject_reason IS NOT NULL
        GROUP BY reject_reason
        ORDER BY reject_reason
    """).fetchall():
        _log_rule(con, source_file, rule_code, "REJECTED", cnt)


# ------------------------------------------------------------------
# 1. PATIENTS
# ------------------------------------------------------------------
def clean_patients(con: duckdb.DuckDBPyConnection) -> None:
    src = "patients.csv"
    all_cols = _all_raw_cols(con, "raw_patients")

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE pat_flagged AS
        SELECT
            *,
            row_number() OVER (PARTITION BY {all_cols} ORDER BY row_num) AS dup_rank,
            row_number() OVER (PARTITION BY TRIM(COALESCE("Id", '')) ORDER BY row_num) AS id_rank,
            CASE WHEN regexp_matches(TRIM(COALESCE("BIRTHDATE", '')), '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}($|T)')
                 THEN TRY_CAST(LEFT(TRIM("BIRTHDATE"), 10) AS DATE) END AS birthdate_parsed,
            CASE WHEN TRIM(COALESCE("DEATHDATE", '')) = '' THEN NULL
                 WHEN regexp_matches(TRIM("DEATHDATE"), '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}($|T)')
                 THEN TRY_CAST(LEFT(TRIM("DEATHDATE"), 10) AS DATE) END AS deathdate_parsed
        FROM raw_patients
    """)

    con.execute("""
        CREATE OR REPLACE TEMP TABLE pat_classified AS
        SELECT
            *,
            CASE
                WHEN dup_rank > 1 THEN 'EXACT_DUPLICATE'
                WHEN TRIM(COALESCE("Id", '')) = '' THEN 'MISSING_PATIENT_ID'
                WHEN id_rank > 1 THEN 'DUPLICATE_PATIENT_ID'
                WHEN birthdate_parsed IS NULL THEN 'INVALID_BIRTHDATE'
                WHEN TRIM(COALESCE("DEATHDATE", '')) <> '' AND deathdate_parsed IS NULL THEN 'INVALID_DEATHDATE'
                WHEN deathdate_parsed IS NOT NULL AND deathdate_parsed < birthdate_parsed THEN 'DEATH_BEFORE_BIRTH'
                ELSE NULL
            END AS reject_reason
        FROM pat_flagged
    """)

    # Détail volontairement neutre : jamais de nom, SSN, adresse ou Id réel
    _record_rejections(con, src, "pat_classified", "'patient_row'")

    con.execute("""
        CREATE OR REPLACE TABLE stg_patients AS
        SELECT
            row_num,
            TRIM("Id") AS raw_patient_id,
            birthdate_parsed AS birthdate,
            deathdate_parsed AS deathdate,
            UPPER(TRIM(COALESCE("GENDER", ''))) AS gender,
            LOWER(TRIM(COALESCE("RACE", ''))) AS race,
            LOWER(TRIM(COALESCE("ETHNICITY", ''))) AS ethnicity,
            TRIM(COALESCE("STATE", '')) AS state
        FROM pat_classified
        WHERE reject_reason IS NULL
    """)


# ------------------------------------------------------------------
# 2. CONDITIONS
# ------------------------------------------------------------------
def clean_conditions(con: duckdb.DuckDBPyConnection) -> None:
    src = "conditions.csv"
    all_cols = _all_raw_cols(con, "raw_conditions")

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE cond_flagged AS
        SELECT
            *,
            row_number() OVER (PARTITION BY {all_cols} ORDER BY row_num) AS dup_rank,
            CASE WHEN regexp_matches(TRIM(COALESCE("START", '')), '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}($|T)')
                 THEN TRY_CAST(LEFT(TRIM("START"), 10) AS DATE) END AS start_date,
            CASE WHEN TRIM(COALESCE("STOP", '')) = '' THEN NULL
                 WHEN regexp_matches(TRIM("STOP"), '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}($|T)')
                 THEN TRY_CAST(LEFT(TRIM("STOP"), 10) AS DATE) END AS stop_date
        FROM raw_conditions
    """)

    con.execute("""
        CREATE OR REPLACE TEMP TABLE cond_classified AS
        SELECT
            c.*,
            CASE
                WHEN c.dup_rank > 1 THEN 'EXACT_DUPLICATE'
                WHEN p.raw_patient_id IS NULL THEN 'UNKNOWN_PATIENT'
                WHEN TRIM(COALESCE(c."CODE", '')) = '' THEN 'MISSING_CODE'
                WHEN c.start_date IS NULL THEN 'INVALID_START_DATE'
                WHEN TRIM(COALESCE(c."STOP", '')) <> '' AND c.stop_date IS NULL THEN 'INVALID_STOP_DATE'
                WHEN c.stop_date IS NOT NULL AND c.stop_date < c.start_date THEN 'STOP_BEFORE_START'
                WHEN c.start_date < p.birthdate THEN 'BEFORE_BIRTHDATE'
                ELSE NULL
            END AS reject_reason
        FROM cond_flagged c
        LEFT JOIN stg_patients p ON TRIM(c."PATIENT") = p.raw_patient_id
    """)

    _record_rejections(con, src, "cond_classified", "'CODE=' || COALESCE(\"CODE\", '')")

    con.execute("""
        CREATE OR REPLACE TABLE stg_conditions AS
        SELECT
            row_num,
            TRIM("PATIENT") AS raw_patient_id,
            start_date,
            stop_date,
            TRIM("CODE") AS code,
            TRIM(COALESCE("DESCRIPTION", '')) AS description
        FROM cond_classified
        WHERE reject_reason IS NULL
    """)

    ts_trimmed = con.execute(
        "SELECT COUNT(*) FROM cond_classified WHERE reject_reason IS NULL AND LENGTH(TRIM(\"START\")) > 10"
    ).fetchone()[0]
    _log_rule(con, src, "TIMESTAMP_TO_DATE", "NORMALIZED", ts_trimmed)


# ------------------------------------------------------------------
# 3. MEDICATIONS
# ------------------------------------------------------------------
def clean_medications(con: duckdb.DuckDBPyConnection) -> None:
    src = "medications.csv"
    all_cols = _all_raw_cols(con, "raw_medications")

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE med_flagged AS
        SELECT
            *,
            row_number() OVER (PARTITION BY {all_cols} ORDER BY row_num) AS dup_rank,
            CASE WHEN regexp_matches(TRIM(COALESCE("START", '')), '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}($|T)')
                 THEN TRY_CAST(LEFT(TRIM("START"), 10) AS DATE) END AS start_date,
            CASE WHEN TRIM(COALESCE("STOP", '')) = '' THEN NULL
                 WHEN regexp_matches(TRIM("STOP"), '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}($|T)')
                 THEN TRY_CAST(LEFT(TRIM("STOP"), 10) AS DATE) END AS stop_date
        FROM raw_medications
    """)

    con.execute("""
        CREATE OR REPLACE TEMP TABLE med_classified AS
        SELECT
            m.*,
            CASE
                WHEN m.dup_rank > 1 THEN 'EXACT_DUPLICATE'
                WHEN p.raw_patient_id IS NULL THEN 'UNKNOWN_PATIENT'
                WHEN TRIM(COALESCE(m."CODE", '')) = '' THEN 'MISSING_CODE'
                WHEN m.start_date IS NULL THEN 'INVALID_START_DATE'
                WHEN TRIM(COALESCE(m."STOP", '')) <> '' AND m.stop_date IS NULL THEN 'INVALID_STOP_DATE'
                WHEN m.stop_date IS NOT NULL AND m.stop_date < m.start_date THEN 'STOP_BEFORE_START'
                WHEN m.start_date < p.birthdate THEN 'BEFORE_BIRTHDATE'
                ELSE NULL
            END AS reject_reason
        FROM med_flagged m
        LEFT JOIN stg_patients p ON TRIM(m."PATIENT") = p.raw_patient_id
    """)

    _record_rejections(con, src, "med_classified", "'CODE=' || COALESCE(\"CODE\", '')")

    # Chaîne raw (r"""...""") pour que \s, \[, \] et \. arrivent intacts à DuckDB
    con.execute(r"""
        CREATE OR REPLACE TABLE stg_medications AS
        SELECT
            row_num,
            TRIM("PATIENT") AS raw_patient_id,
            start_date,
            stop_date,
            TRIM("CODE") AS rxnorm_code,
            CASE
                WHEN LOWER("DESCRIPTION") LIKE '%metformin%' THEN 'metformin'
                ELSE TRIM(regexp_replace(
                    regexp_replace(
                        regexp_replace(LOWER(COALESCE("DESCRIPTION", '')), '\s*\[[^\]]*\]', '', 'g'),
                        '^[0-9]+(\.[0-9]+)?\s*(hr|ml|actuat)\s+', '', 'g'
                    ),
                    '\s+[0-9].*$', '', 'g'
                ))
            END AS generic_name,
            TRIM(COALESCE("REASONCODE", '')) AS reason_code
        FROM med_classified
        WHERE reject_reason IS NULL
    """)

    ts_trimmed = con.execute(
        "SELECT COUNT(*) FROM med_classified WHERE reject_reason IS NULL AND LENGTH(TRIM(\"START\")) > 10"
    ).fetchone()[0]
    brand_stripped = con.execute(
        "SELECT COUNT(*) FROM med_classified WHERE reject_reason IS NULL AND \"DESCRIPTION\" LIKE '%[%'"
    ).fetchone()[0]
    _log_rule(con, src, "TIMESTAMP_TO_DATE", "NORMALIZED", ts_trimmed)
    _log_rule(con, src, "BRAND_TAG_STRIPPED", "NORMALIZED", brand_stripped)


# ------------------------------------------------------------------
# 4. OBSERVATIONS
# ------------------------------------------------------------------
def clean_observations(con: duckdb.DuckDBPyConnection) -> None:
    src = "observations.csv"
    all_cols = _all_raw_cols(con, "raw_observations")

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE obs_flagged AS
        SELECT
            *,
            row_number() OVER (PARTITION BY {all_cols} ORDER BY row_num) AS dup_rank,
            CASE WHEN regexp_matches(TRIM(COALESCE("DATE", '')), '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}($|T)')
                 THEN TRY_CAST(LEFT(TRIM("DATE"), 10) AS DATE) END AS obs_date,
            TRY_CAST(TRIM("VALUE") AS DOUBLE) AS val_num_raw
        FROM raw_observations
    """)

    con.execute("""
        CREATE OR REPLACE TEMP TABLE obs_classified AS
        SELECT
            o.*,
            CASE
                WHEN o.dup_rank > 1 THEN 'EXACT_DUPLICATE'
                WHEN p.raw_patient_id IS NULL THEN 'UNKNOWN_PATIENT'
                WHEN TRIM(COALESCE(o."CODE", '')) = '' THEN 'MISSING_CODE'
                WHEN o.obs_date IS NULL THEN 'INVALID_DATE'
                WHEN o.obs_date < p.birthdate THEN 'BEFORE_BIRTHDATE'
                -- HbA1c : '%' gardé, 'mmol/mol' converti, toute autre unité (ex: mg/dL) rejetée
                WHEN TRIM(COALESCE(o."CODE", '')) = '4548-4'
                     AND TRIM(COALESCE(o."UNITS", '')) NOT IN ('%', 'mmol/mol')
                    THEN 'WRONG_UNIT'
                -- Valeur numérique obligatoire si TYPE='numeric' ou si HbA1c
                WHEN (LOWER(TRIM(COALESCE(o."TYPE", ''))) = 'numeric' OR TRIM(COALESCE(o."CODE", '')) = '4548-4')
                     AND (o.val_num_raw IS NULL OR NOT COALESCE(isfinite(o.val_num_raw), false))
                    THEN 'INVALID_NUMERIC_VALUE'
                ELSE NULL
            END AS reject_reason
        FROM obs_flagged o
        LEFT JOIN stg_patients p ON TRIM(o."PATIENT") = p.raw_patient_id
    """)

    _record_rejections(
        con,
        src,
        "obs_classified",
        "'CODE=' || COALESCE(\"CODE\", '') || ', UNITS=' || COALESCE(\"UNITS\", '')",
    )

    con.execute("""
        CREATE OR REPLACE TABLE stg_observations AS
        SELECT
            row_num,
            TRIM("PATIENT") AS raw_patient_id,
            obs_date,
            TRIM("CODE") AS code,
            TRIM(COALESCE("DESCRIPTION", '')) AS description,
            TRIM(COALESCE("VALUE", '')) AS value_text,
            CASE
                WHEN TRIM("CODE") = '4548-4' AND TRIM(COALESCE("UNITS", '')) = 'mmol/mol'
                    THEN ROUND(0.09148 * val_num_raw + 2.152, 2)
                WHEN LOWER(TRIM(COALESCE("TYPE", ''))) = 'numeric' OR TRIM("CODE") = '4548-4'
                    THEN val_num_raw
                ELSE NULL
            END AS value_num,
            CASE
                WHEN TRIM("CODE") = '4548-4' AND TRIM(COALESCE("UNITS", '')) = 'mmol/mol' THEN '%'
                WHEN TRIM("CODE") = '10834-0' AND TRIM(COALESCE("UNITS", '')) = 'g/L' THEN 'g/dL'
                WHEN TRIM("CODE") = '33914-3' AND TRIM(COALESCE("UNITS", '')) = 'mL/min' THEN 'mL/min/{1.73_m2}'
                WHEN TRIM("CODE") IN ('6768-6', '1742-6', '1920-8') AND TRIM(COALESCE("UNITS", '')) = '[iU]/L' THEN 'U/L'
                ELSE TRIM(COALESCE("UNITS", ''))
            END AS units,
            LOWER(TRIM(COALESCE("TYPE", ''))) AS obs_type
        FROM obs_classified
        WHERE reject_reason IS NULL
    """)

    ts_trimmed = con.execute(
        "SELECT COUNT(*) FROM obs_classified WHERE reject_reason IS NULL AND LENGTH(TRIM(\"DATE\")) > 10"
    ).fetchone()[0]
    hba1c_conv = con.execute(
        "SELECT COUNT(*) FROM obs_classified WHERE reject_reason IS NULL AND TRIM(\"CODE\") = '4548-4' AND TRIM(COALESCE(\"UNITS\", '')) = 'mmol/mol'"
    ).fetchone()[0]
    unit_relabeled = con.execute("""
        SELECT COUNT(*) FROM obs_classified
        WHERE reject_reason IS NULL AND (
            (TRIM("CODE") = '10834-0' AND TRIM(COALESCE("UNITS", '')) = 'g/L') OR
            (TRIM("CODE") = '33914-3' AND TRIM(COALESCE("UNITS", '')) = 'mL/min') OR
            (TRIM("CODE") IN ('6768-6', '1742-6', '1920-8') AND TRIM(COALESCE("UNITS", '')) = '[iU]/L')
        )
    """).fetchone()[0]

    _log_rule(con, src, "TIMESTAMP_TO_DATE", "NORMALIZED", ts_trimmed)
    _log_rule(con, src, "UNIT_CONVERTED_HBA1C_MMOL_MOL", "NORMALIZED", hba1c_conv)
    _log_rule(con, src, "UNIT_LABEL_HARMONIZED", "NORMALIZED", unit_relabeled)


def run_transforms(con: duckdb.DuckDBPyConnection) -> None:
    """Lance les 4 nettoyages dans le bon ordre (patients d'abord pour les clés étrangères)."""
    init_audit_tables(con)
    clean_patients(con)
    clean_conditions(con)
    clean_medications(con)
    clean_observations(con)