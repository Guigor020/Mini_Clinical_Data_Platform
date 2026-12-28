import argparse
import json
import tempfile
from pathlib import Path
import duckdb

from Pipeline.ingest import ingest_raw
from Pipeline.privacy import build_clean_db
from Pipeline.queries import (
    CHALLENGE_QUESTION,
    DEFAULT_K_THRESHOLD,
    count_challenge_question,
)
from Pipeline.transform import run_transforms
from Pipeline.verify import check_no_pii_leaks, check_reconciliation


def _execute_pipeline(
    data_dir: Path,
    out_dir: Path,
    staging_path: Path,
    apply_date_shift: bool,
) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    staging_con = duckdb.connect(str(staging_path))
    try:
        # 1. Ingestion brute
        raw_counts = ingest_raw(staging_con, data_dir)

        # 2. Validation, normalisation et audit
        run_transforms(staging_con)

        # 3. Base propre pseudonymisée (fichier séparé)
        clean_path = build_clean_db(
            staging_con,
            out_dir,
            apply_date_shift=apply_date_shift,
        )

        # 4. Export du journal des rejets (CSV trié, sans PII)
        rej_csv_path = (out_dir / "rejection_log.csv").resolve()
        rej_sql_path = rej_csv_path.as_posix().replace("'", "''")
        staging_con.execute(f"""
            COPY (
                SELECT source_file, row_num, rule_code, reason, detail
                FROM rejection_log
                ORDER BY source_file, row_num
            ) TO '{rej_sql_path}' (HEADER, DELIMITER ',')
        """)

        # 5. Vérification de réconciliation (raw == clean + rejected)
        files_summary = check_reconciliation(staging_con, clean_path, raw_counts)

        # 6. Collecte des compteurs par règle
        rules_rows = staging_con.execute("""
            SELECT source_file, rule_code, action, rows_affected
            FROM rule_counts
            ORDER BY source_file, action, rule_code
        """).fetchall()
        rules_affected = [
            {
                "source_file": r[0],
                "rule_code": r[1],
                "action": r[2],
                "rows_affected": int(r[3]),
            }
            for r in rules_rows
        ]

        # 7. Question de recherche exécutée UNIQUEMENT sur clean_research.duckdb
        clean_con = duckdb.connect(str(clean_path), read_only=True)
        try:
            research_count = count_challenge_question(clean_con)
        finally:
            clean_con.close()

        # 8. Export counts.json
        counts_path = out_dir / "counts.json"
        payload = {
            "date_shift_enabled": apply_date_shift,
            "query_api_k_threshold": DEFAULT_K_THRESHOLD,
            "research_question": CHALLENGE_QUESTION,
            "research_question_count": research_count,
            "files": files_summary,
            "totals": {
                "raw_rows": sum(v["raw_rows"] for v in files_summary.values()),
                "clean_rows": sum(v["clean_rows"] for v in files_summary.values()),
                "rejected_rows": sum(v["rejected_rows"] for v in files_summary.values()),
            },
            "rules_affected": rules_affected,
        }
        counts_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

        # 9. Canari anti-fuite PII sur la DB propre + les fichiers texte exportés
        pii_report = check_no_pii_leaks(staging_con, clean_path, [rej_csv_path, counts_path])
        payload["pii_leak_check"] = pii_report
        counts_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

        return payload
    finally:
        staging_con.close()


def run_pipeline(
    data_dir: Path,
    out_dir: Path,
    apply_date_shift: bool = True,
    staging_db: Path | None = None,
) -> dict:
    if staging_db is not None:
        return _execute_pipeline(data_dir, out_dir, staging_db, apply_date_shift)

    # Staging éphémère : aucune donnée brute ne reste sur disque après l'exécution
    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_staging = Path(tmp_dir) / "internal_staging.duckdb"
        return _execute_pipeline(data_dir, out_dir, tmp_staging, apply_date_shift)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Mini Clinical Data Platform — pipeline reproductible"
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        required=True,
        help="Dossier contenant patients.csv, conditions.csv, medications.csv, observations.csv",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("output"),
        help="Dossier de sortie pour clean_research.duckdb, rejection_log.csv et counts.json",
    )
    parser.add_argument(
        "--no-date-shift",
        action="store_true",
        help="Désactive le décalage de dates par patient (activé par défaut)",
    )
    parser.add_argument(
        "--staging-db",
        type=Path,
        default=None,
        help="Optionnel : chemin où conserver la base brute interne pour inspection",
    )
    args = parser.parse_args()

    result = run_pipeline(
        data_dir=args.data_dir,
        out_dir=args.out_dir,
        apply_date_shift=not args.no_date_shift,
        staging_db=args.staging_db,
    )
    print(f"Pipeline terminé -> {args.out_dir.resolve()}")
    print(f"  Date shift actif       : {result['date_shift_enabled']}")
    print(f"  Lignes brutes          : {result['totals']['raw_rows']:,}")
    print(f"  Lignes propres         : {result['totals']['clean_rows']:,}")
    print(f"  Lignes rejetées        : {result['totals']['rejected_rows']:,}")
    print(f"  Question de recherche  : {result['research_question_count']}")
    print(f"  Canari anti-fuite PII  : {'PASS' if result['pii_leak_check']['passed'] else 'FAIL'}")


if __name__ == "__main__":
    main()