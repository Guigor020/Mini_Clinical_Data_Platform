import csv
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from api import app
from Pipeline.run import run_pipeline

PATIENTS_HEADERS = [
    "Id", "BIRTHDATE", "DEATHDATE", "SSN", "DRIVERS", "PASSPORT",
    "PREFIX", "FIRST", "LAST", "SUFFIX", "MAIDEN", "MARITAL",
    "RACE", "ETHNICITY", "GENDER", "BIRTHPLACE", "ADDRESS", "CITY",
    "STATE", "COUNTY", "ZIP", "LAT", "LON", "HEALTHCARE_EXPENSES",
    "HEALTHCARE_COVERAGE",
]
CONDITIONS_HEADERS = ["START", "STOP", "PATIENT", "ENCOUNTER", "CODE", "DESCRIPTION"]
MEDICATIONS_HEADERS = [
    "START", "STOP", "PATIENT", "PAYER", "ENCOUNTER", "CODE",
    "DESCRIPTION", "BASE_COST", "PAYER_COVERAGE", "DISPENSES",
    "TOTALCOST", "REASONCODE", "REASONDESCRIPTION",
]
OBSERVATIONS_HEADERS = [
    "DATE", "PATIENT", "ENCOUNTER", "CODE", "DESCRIPTION",
    "VALUE", "UNITS", "TYPE",
]


def _write_csv(path: Path, headers: list[str], rows: list[list[str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)


def _build_synthetic_dataset(data_dir: Path) -> None:
    """Crée 4 mini-CSV 100 % synthétiques avec 6 mauvaises entrées injectées."""
    data_dir.mkdir(parents=True, exist_ok=True)

    # 13 patients fictifs (aucune donnée réelle)
    patients_rows = []
    for i in range(13):
        birthdate = "2006-01-01" if i == 12 else "1980-01-01"  # patient 12 = 16 ans en 2022
        patients_rows.append([
            f"SYNTH-PT-{i:04d}", birthdate, "", f"999-00-{i:04d}",
            f"S{i:08d}", f"P{i:08d}Z", "Mr.", f"AliceSynth{i}",
            f"TesterSynth{i}", "", "", "M", "white", "nonhispanic",
            "M", "Boston  Massachusetts  US", f"{100 + i} Synth Ave",
            "Boston", "Massachusetts", "Suffolk County", "02101",
            "42.36", "-71.05", "1000.00", "500.00",
        ])

    # 14 conditions : 13 T2D + 1 maladie rare (patient 12 uniquement -> count=1)
    conditions_rows = [
        ["2021-01-10", "", f"SYNTH-PT-{i:04d}", f"ENC-C-{i}", "44054006", "Diabetes"]
        for i in range(13)
    ]
    conditions_rows.append([
        "2021-05-01", "", "SYNTH-PT-0012", "ENC-RARE", "999999001", "RareTestDisease"
    ])

    # 14 prescriptions : 13 metformines valides + 1 mauvaise (STOP < START)
    medications_rows = [
        [
            "2022-01-01T09:00:00Z", "", f"SYNTH-PT-{i:04d}", "PAYER-0",
            f"ENC-M-{i}", "860975",
            "24 HR Metformin hydrochloride 500 MG Extended Release Oral Tablet",
            "10.00", "5.00", "1", "10.00", "44054006", "Diabetes",
        ]
        for i in range(13)
    ]
    medications_rows.append([
        "2022-06-10T10:00:00Z", "2022-06-01T10:00:00Z", "SYNTH-PT-0000", "PAYER-0",
        "ENC-M-BAD", "860975",
        "24 HR Metformin hydrochloride 500 MG Extended Release Oral Tablet",
        "10.00", "5.00", "1", "10.00", "44054006", "Diabetes",
    ])

    # 13 observations valides + 5 mauvaises entrées injectées = 18 lignes
    observations_rows = []
    # Patients 0..9 : HbA1c = 6.5 % (> 5.7 %) -> 10 patients valides
    for i in range(10):
        observations_rows.append([
            "2022-06-15T10:00:00Z", f"SYNTH-PT-{i:04d}", f"ENC-O-{i}", "4548-4",
            "Hemoglobin A1c/Hemoglobin.total in Blood", "6.5", "%", "numeric",
        ])
    # Patient 10 : 42 mmol/mol -> converti en 5.99 % (> 5.7 %) -> +1 patient (total 11)
    observations_rows.append([
        "2022-06-15T10:00:00Z", "SYNTH-PT-0010", "ENC-O-10", "4548-4",
        "Hemoglobin A1c/Hemoglobin.total in Blood", "42", "mmol/mol", "numeric",
    ])
    # Patient 11 : exactement 5.7 % (borne stricte > 5.7, doit être exclu)
    observations_rows.append([
        "2022-06-15T10:00:00Z", "SYNTH-PT-0011", "ENC-O-11", "4548-4",
        "Hemoglobin A1c/Hemoglobin.total in Blood", "5.7", "%", "numeric",
    ])
    # Patient 12 : 8.0 % mais âgé de 16 ans (doit être exclu)
    observations_rows.append([
        "2022-06-15T10:00:00Z", "SYNTH-PT-0012", "ENC-O-12", "4548-4",
        "Hemoglobin A1c/Hemoglobin.total in Blood", "8.0", "%", "numeric",
    ])

    # --- 5 mauvaises observations ---
    # 1) Doublon exact du patient 0
    observations_rows.append(observations_rows[0].copy())
    # 2) Mauvaise unité (mg/dL au lieu de % ou mmol/mol)
    observations_rows.append([
        "2022-06-20T10:00:00Z", "SYNTH-PT-0011", "ENC-BAD-UNIT", "4548-4",
        "Hemoglobin A1c/Hemoglobin.total in Blood", "140", "mg/dL", "numeric",
    ])
    # 3) Date impossible (30 février)
    observations_rows.append([
        "2024-02-30T10:00:00Z", "SYNTH-PT-0011", "ENC-BAD-DATE", "4548-4",
        "Hemoglobin A1c/Hemoglobin.total in Blood", "7.5", "%", "numeric",
    ])
    # 4) Patient inconnu
    observations_rows.append([
        "2022-06-15T10:00:00Z", "GHOST-PATIENT-999", "ENC-BAD-FK", "4548-4",
        "Hemoglobin A1c/Hemoglobin.total in Blood", "8.1", "%", "numeric",
    ])
    # 5) Valeur non numérique
    observations_rows.append([
        "2022-07-01T10:00:00Z", "SYNTH-PT-0011", "ENC-BAD-VAL", "4548-4",
        "Hemoglobin A1c/Hemoglobin.total in Blood", "not_a_number", "%", "numeric",
    ])

    _write_csv(data_dir / "patients.csv", PATIENTS_HEADERS, patients_rows)
    _write_csv(data_dir / "conditions.csv", CONDITIONS_HEADERS, conditions_rows)
    _write_csv(data_dir / "medications.csv", MEDICATIONS_HEADERS, medications_rows)
    _write_csv(data_dir / "observations.csv", OBSERVATIONS_HEADERS, observations_rows)


@pytest.fixture(scope="module")
def pipeline_outputs(tmp_path_factory: pytest.TempPathFactory) -> dict:
    """Lance le pipeline sur le mini-jeu (avec et sans date shift) une fois pour le module."""
    base = tmp_path_factory.mktemp("clinical_bad_inputs")
    data_dir = base / "raw_data"
    out_shifted = base / "out_shifted"
    out_unshifted = base / "out_unshifted"

    _build_synthetic_dataset(data_dir)
    res_shifted = run_pipeline(data_dir, out_shifted, apply_date_shift=True)
    res_unshifted = run_pipeline(data_dir, out_unshifted, apply_date_shift=False)
    return {
        "out_dir": out_shifted,
        "res_shifted": res_shifted,
        "res_unshifted": res_unshifted,
    }


def _read_rejection_rules(rej_csv: Path) -> list[dict[str, str]]:
    with rej_csv.open("r", encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def test_reconciliation_and_counts(pipeline_outputs: dict) -> None:
    res = pipeline_outputs["res_shifted"]
    assert res["totals"] == {"raw_rows": 59, "clean_rows": 53, "rejected_rows": 6}
    assert res["pii_leak_check"]["passed"] is True


def test_all_bad_rows_caught_and_logged(pipeline_outputs: dict) -> None:
    rej_rows = _read_rejection_rules(pipeline_outputs["out_dir"] / "rejection_log.csv")
    rules = sorted(r["rule_code"] for r in rej_rows)
    assert rules == sorted([
        "STOP_BEFORE_START",
        "EXACT_DUPLICATE",
        "WRONG_UNIT",
        "INVALID_DATE",
        "UNKNOWN_PATIENT",
        "INVALID_NUMERIC_VALUE",
    ])


def test_no_raw_ids_in_rejection_log(pipeline_outputs: dict) -> None:
    content = (pipeline_outputs["out_dir"] / "rejection_log.csv").read_text(encoding="utf-8")
    assert "SYNTH-PT-" not in content
    assert "GHOST-PATIENT-999" not in content
    assert "999-00-" not in content
    assert "AliceSynth" not in content


def test_hba1c_conversion_and_date_shift_invariance(pipeline_outputs: dict) -> None:
    res_s = pipeline_outputs["res_shifted"]
    res_u = pipeline_outputs["res_unshifted"]
    # 10 patients (6.5 %) + 1 patient (42 mmol/mol -> 5.99 %) = 11 ; 5.7 % et 16 ans exclus
    assert res_s["research_question_count"] == 11
    assert res_u["research_question_count"] == 11

    conv_rules = [
        r for r in res_s["rules_affected"]
        if r["rule_code"] == "UNIT_CONVERTED_HBA1C_MMOL_MOL"
    ]
    assert len(conv_rules) == 1 and conv_rules[0]["rows_affected"] == 1


def test_api_privacy_suppression_and_sql_guard(
    pipeline_outputs: dict,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    out_dir: Path = pipeline_outputs["out_dir"]
    monkeypatch.setenv("CLEAN_DB_PATH", str(out_dir / "clean_research.duckdb"))
    monkeypatch.setenv("COUNTS_JSON_PATH", str(out_dir / "counts.json"))
    client = TestClient(app)

    # 1) Question de recherche -> 11 (>= 10) -> HTTP 200
    r_main = client.get("/research-question")
    assert r_main.status_code == 200
    assert r_main.json()["count"] == 11
    assert r_main.json()["suppressed"] is False

    # 2) Maladie rare (1 seul patient) -> HTTP 403, compte masqué
    r_rare = client.get("/count/condition", params={"code": "999999001"})
    assert r_rare.status_code == 403
    assert r_rare.json()["suppressed"] is True
    assert r_rare.json()["count"] is None

    # 3) Aucun patient (count == 0) -> aussi HTTP 403 (évite de confirmer une absence)
    r_zero = client.get("/count/condition", params={"code": "000000000"})
    assert r_zero.status_code == 403
    assert r_zero.json()["count"] is None

    # 4) Cas limite exact == 10 (adultes + metformine + HbA1c > 6.0 %) -> HTTP 200
    r_ten = client.post("/count/cohort", json={
        "diagnosis_code": "44054006",
        "drug_name": "metformin",
        "min_age_at_drug": 18,
        "lab_code": "4548-4",
        "lab_op": ">",
        "lab_value": 6.0,
        "lab_units": "%",
        "after_first_drug": True,
    })
    assert r_ten.status_code == 200
    assert r_ten.json()["count"] == 10

    # 5) Tentative d'injection SQL via lab_op -> HTTP 400
    r_inj = client.post("/count/cohort", json={
        "lab_code": "4548-4",
        "lab_op": "> 0 OR 1=1--",
        "lab_value": 5.0,
    })
    assert r_inj.status_code == 400

    # 6) Audit JSON accessible sans PII
    r_audit = client.get("/audit")
    assert r_audit.status_code == 200
    assert "pii_leak_check" in r_audit.json()
    assert "SYNTH-PT-" not in json.dumps(r_audit.json())