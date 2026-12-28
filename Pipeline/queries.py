import math
import duckdb

DEFAULT_K_THRESHOLD = 10

CHALLENGE_QUESTION = (
    "How many patients aged 18 or over when they started metformin, "
    "with type 2 diabetes, had at least one HbA1c above 5.7% after "
    "their first metformin date?"
)

# Liste blanche d'opérateurs SQL : bloque toute injection via lab_op
ALLOWED_OPS = {
    ">": ">",
    ">=": ">=",
    "<": "<",
    "<=": "<=",
    "=": "=",
}


def _clean_text(value: str | None, lowercase: bool = False) -> str | None:
    """Convertit les chaînes vides ou espaces (ex. formulaires HTML) en None."""
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    return cleaned.lower() if lowercase else cleaned


def apply_privacy_threshold(count: int, k: int = DEFAULT_K_THRESHOLD) -> dict:
    """Refuse tout comptage strictement inférieur à k (y compris 0)."""
    if count < k:
        return {
            "suppressed": True,
            "count": None,
            "k_threshold": k,
            "reason": f"Count suppressed: fewer than {k} patients matched.",
        }
    return {
        "suppressed": False,
        "count": int(count),
        "k_threshold": k,
        "reason": None,
    }


def count_cohort(
    con: duckdb.DuckDBPyConnection,
    diagnosis_code: str | None = None,
    drug_name: str | None = None,
    min_age_at_drug: int | None = None,
    lab_code: str | None = None,
    lab_op: str | None = None,
    lab_value: float | None = None,
    lab_units: str | None = None,
    after_first_drug: bool = False,
) -> int:
    """Compte les patients distincts sur clean_research.duckdb selon les filtres fournis."""
    diagnosis_code = _clean_text(diagnosis_code)
    drug_name = _clean_text(drug_name, lowercase=True)
    lab_code = _clean_text(lab_code)
    lab_op = _clean_text(lab_op)
    lab_units = _clean_text(lab_units)

    if min_age_at_drug is not None:
        if not drug_name:
            raise ValueError("min_age_at_drug requires drug_name.")
        if (
            isinstance(min_age_at_drug, bool)
            or not isinstance(min_age_at_drug, int)
            or not (0 <= min_age_at_drug <= 130)
        ):
            raise ValueError("min_age_at_drug must be an integer between 0 and 130.")

    if after_first_drug and not (drug_name and lab_code):
        raise ValueError("after_first_drug requires both drug_name and lab_code.")

    if (lab_op is not None or lab_units is not None) and not lab_code:
        raise ValueError("lab_op, lab_value, and lab_units require lab_code.")

    if (lab_op is None) != (lab_value is None):
        raise ValueError("lab_op and lab_value must be provided together.")

    if lab_op is not None and lab_op not in ALLOWED_OPS:
        raise ValueError(f"Unsupported lab operator: {lab_op}. Allowed: {list(ALLOWED_OPS)}")

    if lab_value is not None and not math.isfinite(float(lab_value)):
        raise ValueError("lab_value must be a finite number.")

    ctes: list[str] = []
    joins: list[str] = []
    where: list[str] = []
    params: list = []

    if drug_name:
        ctes.append("""
            first_drug AS (
                SELECT patient_uid, MIN(start_date) AS first_drug_date
                FROM medications
                WHERE generic_name = ?
                GROUP BY patient_uid
            )
        """)
        joins.append("JOIN first_drug fd ON fd.patient_uid = p.patient_uid")
        params.append(drug_name)

        if min_age_at_drug is not None:
            # Âge exact en années calendaires (min_age_at_drug est déjà validé entier 0..130)
            where.append(
                f"fd.first_drug_date >= (p.birthdate + INTERVAL {min_age_at_drug} YEAR)::DATE"
            )

    if diagnosis_code:
        where.append("""
            EXISTS (
                SELECT 1
                FROM conditions c
                WHERE c.patient_uid = p.patient_uid AND c.code = ?
            )
        """)
        params.append(diagnosis_code)

    if lab_code:
        lab_conds = ["o.patient_uid = p.patient_uid", "o.code = ?"]
        params.append(lab_code)

        if lab_units:
            lab_conds.append("o.units = ?")
            params.append(lab_units)

        if lab_op is not None and lab_value is not None:
            lab_conds.append(
                f"o.value_num IS NOT NULL AND o.value_num {ALLOWED_OPS[lab_op]} ?"
            )
            params.append(float(lab_value))

        if after_first_drug:
            # Strictement un jour calendaire APRÈS la première date de prescription
            lab_conds.append("o.obs_date > fd.first_drug_date")

        where.append(
            f"EXISTS (SELECT 1 FROM observations o WHERE {' AND '.join(lab_conds)})"
        )

    cte_sql = f"WITH {', '.join(ctes)}\n" if ctes else ""
    join_sql = "\n".join(joins)
    where_sql = f"WHERE {' AND '.join(where)}" if where else ""
    sql = (
        f"{cte_sql}"
        "SELECT COUNT(DISTINCT p.patient_uid)\n"
        "FROM patients p\n"
        f"{join_sql}\n"
        f"{where_sql}"
    )

    return int(con.execute(sql, params).fetchone()[0])


def count_challenge_question(con: duckdb.DuckDBPyConnection) -> int:
    """Exécute la question exacte du challenge via la fonction paramétrée."""
    return count_cohort(
        con,
        diagnosis_code="44054006",
        drug_name="metformin",
        min_age_at_drug=18,
        lab_code="4548-4",
        lab_op=">",
        lab_value=5.7,
        lab_units="%",
        after_first_drug=True,
    )