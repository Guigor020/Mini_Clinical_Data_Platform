from pathlib import Path
import duckdb

TABLE_PAIRS = [
    ("patients.csv", "raw_patients", "stg_patients", "patients"),
    ("conditions.csv", "raw_conditions", "stg_conditions", "conditions"),
    ("medications.csv", "raw_medications", "stg_medications", "medications"),
    ("observations.csv", "raw_observations", "stg_observations", "observations"),
]

# Colonnes qui ne doivent JAMAIS exister dans clean_research.duckdb
FORBIDDEN_COL_NAMES = {
    "id", "raw_patient_id", "ssn", "drivers", "passport",
    "prefix", "first", "last", "suffix", "maiden",
    "address", "city", "zip", "lat", "lon", "birthplace",
    "healthcare_expenses", "healthcare_coverage",
}

# Colonnes PII dont les VALEURS sont scannées dans toute la base propre
PII_VALUE_COLS = ["Id", "SSN", "DRIVERS", "PASSPORT", "ADDRESS", "FIRST", "LAST", "MAIDEN"]

# Identifiants directs longs (faible risque de faux positif en recherche sous-chaîne)
DIRECT_ID_COLS = ["Id", "SSN", "DRIVERS", "PASSPORT", "ADDRESS"]


def check_reconciliation(
    staging_con: duckdb.DuckDBPyConnection,
    clean_path: Path,
    raw_counts: dict[str, int],
) -> dict[str, dict[str, int]]:
    """Vérifie que raw == clean + rejected et que stg == clean sur chaque fichier."""
    clean_con = duckdb.connect(str(clean_path), read_only=True)
    summary: dict[str, dict[str, int]] = {}
    try:
        for fname, _, stg_tbl, clean_tbl in TABLE_PAIRS:
            n_raw = raw_counts[fname]
            n_stg = staging_con.execute(f"SELECT COUNT(*) FROM {stg_tbl}").fetchone()[0]
            n_clean = clean_con.execute(f"SELECT COUNT(*) FROM {clean_tbl}").fetchone()[0]
            n_rej = staging_con.execute(
                "SELECT COUNT(*) FROM rejection_log WHERE source_file = ?",
                [fname],
            ).fetchone()[0]

            if n_raw != n_stg + n_rej:
                raise AssertionError(
                    f"Déséquilibre staging sur {fname}: raw={n_raw}, stg={n_stg}, rej={n_rej}"
                )
            if n_stg != n_clean:
                raise AssertionError(
                    f"Perte lors de l'export propre sur {fname}: stg={n_stg}, clean={n_clean}"
                )

            summary[fname] = {
                "raw_rows": n_raw,
                "clean_rows": n_clean,
                "rejected_rows": n_rej,
            }
    finally:
        clean_con.close()

    return summary


def check_no_pii_leaks(
    staging_con: duckdb.DuckDBPyConnection,
    clean_path: Path,
    text_output_paths: list[Path],
) -> dict[str, object]:
    """Canari anti-fuite : échoue si un identifiant brut apparaît dans un livrable."""
    # 1) Liste unique des valeurs PII issues de raw_patients (reste en TEMP)
    union_sql = " UNION ".join(
        f"""
        SELECT DISTINCT TRIM("{col}") AS val
        FROM raw_patients
        WHERE "{col}" IS NOT NULL AND LENGTH(TRIM("{col}")) >= 4
        """
        for col in PII_VALUE_COLS
    )
    staging_con.execute(f"CREATE OR REPLACE TEMP TABLE pii_canary AS {union_sql}")

    # 2) Attache clean_research.duckdb en lecture seule pour scanner schéma + valeurs
    clean_sql_path = clean_path.resolve().as_posix().replace("'", "''")
    staging_con.execute(f"ATTACH '{clean_sql_path}' AS clean_ro (READ_ONLY)")

    value_leaks: list[str] = []
    forbidden_cols_found: list[str] = []
    try:
        for _, _, _, clean_tbl in TABLE_PAIRS:
            cols = staging_con.execute(f"DESCRIBE clean_ro.{clean_tbl}").fetchall()
            for col_name, col_type, *_ in cols:
                if col_name.lower() in FORBIDDEN_COL_NAMES:
                    forbidden_cols_found.append(f"{clean_tbl}.{col_name}")

                if "CHAR" in col_type.upper() or "TEXT" in col_type.upper():
                    hits = staging_con.execute(f"""
                        SELECT COUNT(*)
                        FROM clean_ro.{clean_tbl} t
                        JOIN pii_canary p ON TRIM(t."{col_name}") = p.val
                    """).fetchone()[0]
                    if hits > 0:
                        value_leaks.append(f"{clean_tbl}.{col_name} ({hits} match(es))")
    finally:
        staging_con.execute("DETACH clean_ro")

    # 3) Scanne aussi les fichiers texte exportés (rejection_log.csv, counts.json)
    direct_ids = set()
    for col in DIRECT_ID_COLS:
        rows = staging_con.execute(
            f'SELECT DISTINCT TRIM("{col}") FROM raw_patients WHERE "{col}" IS NOT NULL AND LENGTH(TRIM("{col}")) >= 6'
        ).fetchall()
        direct_ids.update(r[0] for r in rows)

    text_leaks: list[str] = []
    for path in text_output_paths:
        if not path.exists():
            continue
        content = path.read_text(encoding="utf-8")
        # Ne journalise JAMAIS la valeur réelle si une fuite est trouvée, juste le fichier et le compteur
        n_hits = sum(1 for val in direct_ids if val in content)
        if n_hits > 0:
            text_leaks.append(f"{path.name} ({n_hits} direct ID(s) found)")

    passed = not (forbidden_cols_found or value_leaks or text_leaks)
    report = {
        "passed": passed,
        "forbidden_columns_found": forbidden_cols_found,
        "db_value_leaks": value_leaks,
        "text_file_leaks": text_leaks,
    }
    if not passed:
        raise RuntimeError(f"ALERTE FUITE PII détectée : {report}")

    return report