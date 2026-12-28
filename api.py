import json
import os
from contextlib import contextmanager
from pathlib import Path

import duckdb
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel, Field

from Pipeline.queries import (
    CHALLENGE_QUESTION,
    DEFAULT_K_THRESHOLD,
    apply_privacy_threshold,
    count_challenge_question,
    count_cohort,
)

STATIC_INDEX = Path(__file__).resolve().parent / "static" / "index.html"

app = FastAPI(
    title="Mini Clinical Data Platform — Query API",
    description=(
        "Aggregate-only clinical research API. Reads strictly from the anonymized "
        "clean_research.duckdb store, never returns individual records, and refuses "
        f"counts under {DEFAULT_K_THRESHOLD}."
    ),
    version="1.0.0",
)


def _get_clean_db_path() -> Path:
    return Path(os.environ.get("CLEAN_DB_PATH", "output/clean_research.duckdb"))


def _get_counts_json_path() -> Path:
    return Path(os.environ.get("COUNTS_JSON_PATH", "output/counts.json"))


@contextmanager
def open_clean_db():
    """Ouvre la base anonymisée en lecture seule, et la ferme à la fin de la requête."""
    db_path = _get_clean_db_path()
    if not db_path.exists():
        raise HTTPException(
            status_code=503,
            detail=f"Clean database not found at '{db_path}'. Run pipeline.run first.",
        )
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        yield con
    finally:
        con.close()


def _privacy_response(count: int, filters: dict | None = None) -> JSONResponse:
    """Applique le seuil k=10 : HTTP 403 si < 10, sinon HTTP 200 avec le comptage."""
    result = apply_privacy_threshold(count, k=DEFAULT_K_THRESHOLD)
    if filters is not None:
        result["filters"] = filters
    status_code = 403 if result["suppressed"] else 200
    return JSONResponse(status_code=status_code, content=result)


class CohortRequest(BaseModel):
    diagnosis_code: str | None = Field(default=None, examples=["44054006"])
    drug_name: str | None = Field(default=None, examples=["metformin"])
    min_age_at_drug: int | None = Field(default=None, ge=0, le=130, examples=[18])
    lab_code: str | None = Field(default=None, examples=["4548-4"])
    lab_op: str | None = Field(default=None, examples=[">"])
    lab_value: float | None = Field(default=None, examples=[5.7])
    lab_units: str | None = Field(default=None, examples=["%"])
    after_first_drug: bool = Field(default=False, examples=[True])


@app.get("/", include_in_schema=False)
def root():
    if STATIC_INDEX.exists():
        return FileResponse(STATIC_INDEX)
    return RedirectResponse(url="/docs")


@app.get("/health")
def health():
    return {
        "status": "ok",
        "clean_db_present": _get_clean_db_path().exists(),
        "k_threshold": DEFAULT_K_THRESHOLD,
    }


@app.get("/audit")
def get_audit_summary():
    """Retourne counts.json (métadonnées non identifiantes issues du pipeline)."""
    counts_path = _get_counts_json_path()
    if not counts_path.exists():
        raise HTTPException(
            status_code=404,
            detail=f"Audit file not found at '{counts_path}'. Run pipeline.run first.",
        )
    return json.loads(counts_path.read_text(encoding="utf-8"))


@app.get(
    "/research-question",
    responses={403: {"description": "Count suppressed (fewer than 10 patients)"}},
)
def research_question():
    """Répond à la question exacte du challenge via la base anonymisée."""
    with open_clean_db() as con:
        count = count_challenge_question(con)
    payload = apply_privacy_threshold(count, k=DEFAULT_K_THRESHOLD)
    payload["question"] = CHALLENGE_QUESTION
    status_code = 403 if payload["suppressed"] else 200
    return JSONResponse(status_code=status_code, content=payload)


@app.get(
    "/count/condition",
    responses={403: {"description": "Count suppressed (fewer than 10 patients)"}},
)
def count_by_condition(
    code: str = Query(..., description="SNOMED condition code, e.g. 44054006"),
):
    with open_clean_db() as con:
        count = count_cohort(con, diagnosis_code=code)
    return _privacy_response(count, {"diagnosis_code": code})


@app.get(
    "/count/drug",
    responses={403: {"description": "Count suppressed (fewer than 10 patients)"}},
)
def count_by_drug(
    name: str = Query(..., description="Generic drug name (lowercase), e.g. metformin"),
):
    with open_clean_db() as con:
        count = count_cohort(con, drug_name=name)
    return _privacy_response(count, {"drug_name": name.strip().lower()})


@app.get(
    "/count/lab",
    responses={403: {"description": "Count suppressed (fewer than 10 patients)"}},
)
def count_by_lab(
    loinc: str = Query(..., description="LOINC code, e.g. 4548-4"),
    op: str | None = Query(default=None, description="One of: >, >=, <, <=, ="),
    value: float | None = Query(default=None, description="Numeric threshold, e.g. 5.7"),
    units: str | None = Query(default=None, description="Unit, e.g. %"),
):
    try:
        with open_clean_db() as con:
            count = count_cohort(
                con,
                lab_code=loinc,
                lab_op=op,
                lab_value=value,
                lab_units=units,
            )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return _privacy_response(
        count,
        {"lab_code": loinc, "lab_op": op, "lab_value": value, "lab_units": units},
    )


@app.post(
    "/count/cohort",
    responses={403: {"description": "Count suppressed (fewer than 10 patients)"}},
)
def count_custom_cohort(req: CohortRequest):
    """Compte une cohorte combinant diagnostic, médicament, âge minimal et labo."""
    try:
        with open_clean_db() as con:
            count = count_cohort(
                con,
                diagnosis_code=req.diagnosis_code,
                drug_name=req.drug_name,
                min_age_at_drug=req.min_age_at_drug,
                lab_code=req.lab_code,
                lab_op=req.lab_op,
                lab_value=req.lab_value,
                lab_units=req.lab_units,
                after_first_drug=req.after_first_drug,
            )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return _privacy_response(count, req.model_dump())