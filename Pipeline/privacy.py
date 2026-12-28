import hashlib
import hmac
import os
import secrets
from pathlib import Path
import duckdb


def make_patient_uid(raw_id: str, secret_salt: bytes) -> str:
    """Transforme un Id réel en faux ID stable (PT- + 16 caractères hex)."""
    digest = hmac.new(
        secret_salt,
        raw_id.strip().encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    return f"PT-{digest[:16]}"


def make_shift_days(raw_id: str, secret_salt: bytes) -> int:
    """Calcule un décalage fixe non nul dans [-365, 365] jours pour un patient."""
    digest = hmac.new(
        secret_salt,
        f"shift:{raw_id.strip()}".encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    offset = (int(digest[:8], 16) % 730) - 365
    return offset if offset != 0 else 1


def build_clean_db(
    staging_con: duckdb.DuckDBPyConnection,
    out_dir: Path,
    apply_date_shift: bool = False,
) -> Path:
    """Construit output/clean_research.duckdb (séparé, sans PII) à partir de stg_*."""
    out_dir.mkdir(parents=True, exist_ok=True)
    clean_path = (out_dir / "clean_research.duckdb").resolve()
    if clean_path.exists():
        clean_path.unlink()

    # Clé secrète externe si définie, sinon clé aléatoire propre à ce run
    salt_env = os.environ.get("PIPELINE_SALT")
    secret_salt = salt_env.encode("utf-8") if salt_env else secrets.token_bytes(32)

    raw_ids = [
        r[0]
        for r in staging_con.execute(
            "SELECT DISTINCT raw_patient_id FROM stg_patients"
        ).fetchall()
    ]
    mapping_rows = [
        (
            rid,
            make_patient_uid(rid, secret_salt),
            make_shift_days(rid, secret_salt) if apply_date_shift else 0,
        )
        for rid in raw_ids
    ]

    # Table de correspondance stockée UNIQUEMENT dans internal_staging.duckdb
    staging_con.execute(
        "CREATE OR REPLACE TABLE id_map (raw_patient_id VARCHAR, patient_uid VARCHAR, shift_days INT)"
    )
    staging_con.executemany("INSERT INTO id_map VALUES (?, ?, ?)", mapping_rows)

    # ATTACH sous un autre fichier (.as_posix() évite les soucis de '\' sous Windows)
    clean_sql_path = clean_path.as_posix().replace("'", "''")
    staging_con.execute(f"ATTACH '{clean_sql_path}' AS clean")

    try:
        staging_con.execute("""
            CREATE TABLE clean.patients AS
            SELECT
                m.patient_uid,
                p.birthdate + m.shift_days AS birthdate,
                CASE WHEN p.deathdate IS NOT NULL
                     THEN p.deathdate + m.shift_days END AS deathdate,
                p.gender,
                p.race,
                p.ethnicity,
                p.state
            FROM stg_patients p
            JOIN id_map m ON p.raw_patient_id = m.raw_patient_id
        """)

        staging_con.execute("""
            CREATE TABLE clean.conditions AS
            SELECT
                m.patient_uid,
                c.start_date + m.shift_days AS start_date,
                CASE WHEN c.stop_date IS NOT NULL
                     THEN c.stop_date + m.shift_days END AS stop_date,
                c.code,
                c.description
            FROM stg_conditions c
            JOIN id_map m ON c.raw_patient_id = m.raw_patient_id
        """)

        staging_con.execute("""
            CREATE TABLE clean.medications AS
            SELECT
                m.patient_uid,
                med.start_date + m.shift_days AS start_date,
                CASE WHEN med.stop_date IS NOT NULL
                     THEN med.stop_date + m.shift_days END AS stop_date,
                med.rxnorm_code,
                med.generic_name,
                med.reason_code
            FROM stg_medications med
            JOIN id_map m ON med.raw_patient_id = m.raw_patient_id
        """)

        staging_con.execute("""
            CREATE TABLE clean.observations AS
            SELECT
                m.patient_uid,
                o.obs_date + m.shift_days AS obs_date,
                o.code,
                o.description,
                o.value_text,
                o.value_num,
                o.units,
                o.obs_type
            FROM stg_observations o
            JOIN id_map m ON o.raw_patient_id = m.raw_patient_id
        """)
    finally:
        staging_con.execute("DETACH clean")

    return clean_path