import json
import os
import tempfile
import threading
from contextlib import contextmanager
from pathlib import Path

import duckdb
from fastapi import FastAPI, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool

from Pipeline.queries import (
    CHALLENGE_QUESTION,
    DEFAULT_K_THRESHOLD,
    apply_privacy_threshold,
    count_challenge_question,
    count_cohort,
)
from Pipeline.run import run_pipeline

STATIC_INDEX = Path(__file__).resolve().parent / "static" / "index.html"

REQUIRED_CSV_FILES = (
    "patients.csv",
    "conditions.csv",
    "medications.csv",
    "observations.csv",
)
_UPLOAD_CHUNK_BYTES = 1024 * 1024  # 1 MB
_MAX_UPLOAD_BYTES = int(os.environ.get("MAX_UPLOAD_MB", "500")) * 1024 * 1024
_PIPELINE_LOCK = threading.Lock()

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
            detail=f"Clean database not found at '{db_path}'. Upload the 4 CSV files or run pipeline.run first.",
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


async def _save_uploaded_csvs(
    files: list[UploadFile],
    target_dir: Path,
) -> tuple[list[str], list[str]]:
    """Enregistre uniquement les 4 CSV attendus en streaming dans un dossier temporaire."""
    saved: dict[str, int] = {}
    ignored: list[str] = []
    total_bytes = 0

    for upload in files:
        raw_name = (upload.filename or "").replace("\\", "/")
        base_display = Path(raw_name).name
        base_key = base_display.lower()
        if not base_key:
            await upload.close()
            continue
        if base_key not in REQUIRED_CSV_FILES:
            ignored.append(base_display)
            await upload.close()
            continue
        if base_key in saved:
            await upload.close()
            raise HTTPException(
                status_code=400,
                detail=f"Duplicate file received for '{base_key}'.",
            )

        dest = target_dir / base_key
        file_bytes = 0
        try:
            with dest.open("wb") as out_f:
                while chunk := await upload.read(_UPLOAD_CHUNK_BYTES):
                    file_bytes += len(chunk)
                    total_bytes += len(chunk)
                    if total_bytes > _MAX_UPLOAD_BYTES:
                        raise HTTPException(
                            status_code=413,
                            detail=f"Upload exceeds the {_MAX_UPLOAD_BYTES // (1024 * 1024)} MB limit.",
                        )
                    out_f.write(chunk)
        finally:
            await upload.close()

        if file_bytes == 0:
            raise HTTPException(
                status_code=400,
                detail=f"File '{base_key}' is empty.",
            )
        saved[base_key] = file_bytes

    missing = [name for name in REQUIRED_CSV_FILES if name not in saved]
    if missing:
        raise HTTPException(
            status_code=400,
            detail=f"Missing required CSV file(s): {', '.join(missing)}.",
        )
    return sorted(saved.keys()), ignored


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


@app.post("/run-pipeline")
async def run_pipeline_endpoint(
    files: list[UploadFile] = File(...),
    apply_date_shift: bool = Form(default=True),
):
    """Reçoit les 4 CSV, exécute le pipeline dans un dossier temporaire et publie la base propre."""
    if not _PIPELINE_LOCK.acquire(blocking=False):
        for upload in files:
            await upload.close()
        raise HTTPException(
            status_code=409,
            detail="A pipeline run is already in progress. Please wait for it to finish.",
        )

    try:
        db_path = _get_clean_db_path()
        counts_path = _get_counts_json_path()
        db_dir = db_path.parent
        counts_dir = counts_path.parent
        db_dir.mkdir(parents=True, exist_ok=True)
        counts_dir.mkdir(parents=True, exist_ok=True)

        with tempfile.TemporaryDirectory() as tmp_raw_str:
            tmp_raw_dir = Path(tmp_raw_str)
            saved_files, ignored_files = await _save_uploaded_csvs(files, tmp_raw_dir)

            def _run_and_swap() -> dict:
                with tempfile.TemporaryDirectory(dir=db_dir) as tmp_out_str:
                    tmp_out_dir = Path(tmp_out_str)
                    summary = run_pipeline(
                        data_dir=tmp_raw_dir,
                        out_dir=tmp_out_dir,
                        apply_date_shift=apply_date_shift,
                    )

                    # Remplacement atomique uniquement après réussite complète
                    os.replace(tmp_out_dir / "clean_research.duckdb", db_path)

                    tmp_rej = tmp_out_dir / "rejection_log.csv"
                    if tmp_rej.exists():
                        os.replace(tmp_rej, db_dir / "rejection_log.csv")

                    fd, tmp_counts_str = tempfile.mkstemp(dir=counts_dir, suffix=".json")
                    os.close(fd)
                    tmp_counts_file = Path(tmp_counts_str)
                    try:
                        tmp_counts_file.write_text(
                            (tmp_out_dir / "counts.json").read_text(encoding="utf-8"),
                            encoding="utf-8",
                        )
                        os.replace(tmp_counts_file, counts_path)
                    finally:
                        tmp_counts_file.unlink(missing_ok=True)

                    return summary

            try:
                result = await run_in_threadpool(_run_and_swap)
            except (ValueError, FileNotFoundError, RuntimeError, duckdb.Error) as exc:
                raise HTTPException(
                    status_code=400,
                    detail=f"Pipeline failed ({type(exc).__name__}): {exc}",
                ) from exc

        return {
            "status": "completed",
            "files_processed": saved_files,
            "files_ignored": ignored_files,
            "date_shift_enabled": result["date_shift_enabled"],
            "totals": result["totals"],
            "research_question_count": result["research_question_count"],
            "pii_leak_check": result.get("pii_leak_check"),
        }
    finally:
        _PIPELINE_LOCK.release()


@app.get("/audit")
def get_audit_summary():
    """Retourne counts.json (métadonnées non identifiantes issues du pipeline)."""
    counts_path = _get_counts_json_path()
    if not counts_path.exists():
        raise HTTPException(
            status_code=404,
            detail=f"Audit file not found at '{counts_path}'. Upload the 4 CSV files or run pipeline.run first.",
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
