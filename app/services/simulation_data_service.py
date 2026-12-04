from __future__ import annotations

import csv
from datetime import datetime, timezone
import os
from pathlib import Path
from collections.abc import Sequence

from fastapi import HTTPException
import pyarrow as pa
from pyarrow import csv as arrow_csv, parquet

from app.config import settings
from app.utils.attempt_artifacts import current_artifact_dir


def _job_root(job_id: str) -> Path:
    clean_id = str(job_id).strip().strip("/\\")
    if not clean_id or ".." in clean_id or "/" in clean_id or "\\" in clean_id:
        raise HTTPException(status_code=400, detail="Invalid job_id")
    return Path(settings.JOBS_DIR) / clean_id


def _session_candidates(root: Path) -> list[Path]:
    if not root.exists():
        return []
    if not root.is_dir():
        return []
    base = root.resolve()
    children = [item for item in root.iterdir() if item.is_dir() and item.resolve().is_relative_to(base)]
    if children:
        return sorted(children, key=lambda item: item.stat().st_mtime)
    return [root]


def _select_session(root: Path, requested_session: str | None) -> tuple[str, Path]:
    candidates = _session_candidates(root)
    if not candidates:
        raise HTTPException(status_code=404, detail="No simulation data found for this job")

    if not requested_session or requested_session == "latest":
        chosen = candidates[-1]
        if chosen == root:
            return "root", chosen
        return chosen.name, chosen

    if requested_session == "root":
        if root in candidates:
            return "root", root
        raise HTTPException(status_code=404, detail="Root simulation session not found")

    for candidate in candidates:
        if candidate.name == requested_session:
            return requested_session, candidate

    raise HTTPException(status_code=404, detail=f"Simulation session '{requested_session}' not found")


def _iter_data_files(session_path: Path) -> list[Path]:
    root = session_path.resolve()
    files = [
        path
        for path in session_path.rglob("*")
        if path.suffix.lower() in {".csv", ".parquet"}
        and path.is_file()
        and path.resolve().is_relative_to(root)
    ]
    return sorted(files, key=lambda item: str(item.relative_to(session_path)).lower())


def _to_epoch_seconds(raw: str) -> datetime | None:
    value = raw.strip()
    if not value:
        return None
    try:
        numeric = float(value)
    except ValueError:
        numeric = None

    if numeric is not None:
        if numeric > 9999999999:
            numeric = numeric / 1000.0
        if numeric > 0:
            try:
                return datetime.fromtimestamp(numeric, tz=timezone.utc)
            except (OverflowError, OSError, ValueError):
                return None
    return None


def _to_datetime(raw: str) -> datetime | None:
    parsed_epoch = _to_epoch_seconds(raw)
    if parsed_epoch is not None:
        return parsed_epoch

    value = raw.strip()
    if not value:
        return None
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _time_column(names: Sequence[str]) -> int | None:
    for label in ("timestamp", "datetime", "date", "time"):
        for index, name in enumerate(names):
            if label in name.lower():
                return index
    return None


def _extract_available_days(path: Path, days: set[str]) -> None:
    try:
        if path.suffix.lower() == ".parquet":
            with parquet.ParquetFile(path) as source:
                names = source.schema_arrow.names
                col = _time_column(names)
                if col is not None:
                    for batch in source.iter_batches(columns=[names[col]]):
                        for value in batch.column(0).to_pylist():
                            if value is not None and (stamp := _to_datetime(str(value))):
                                days.add(stamp.date().isoformat())
            return
        with path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.reader(handle)
            header = next(reader, None)
            if not header:
                return
            ts_index = _time_column(header) or 0
            for row in reader:
                if ts_index >= len(row):
                    continue
                dt = _to_datetime(row[ts_index])
                if dt is None:
                    continue
                days.add(dt.date().isoformat())
    except (OSError, pa.ArrowInvalid):
        return


def _normalise_relative_path(value: str) -> Path:
    normalized = Path(value.replace("\\", "/"))
    if normalized.is_absolute():
        raise HTTPException(status_code=400, detail="relative_path must be relative")
    if ".." in normalized.parts:
        raise HTTPException(status_code=400, detail="Invalid relative_path")
    if not normalized.parts or str(normalized) in {"", "."}:
        raise HTTPException(status_code=400, detail="Invalid relative_path")
    return normalized


def _resolve_target_within(base: Path, rel: Path) -> Path | None:
    base_resolved = base.resolve()
    target = (base_resolved / rel).resolve()
    if not str(target).startswith(str(base_resolved) + os.sep) and target != base_resolved:
        return None
    if not target.exists() or not target.is_file():
        return None
    return target


def _media_type_for(path: Path) -> str:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        return "text/csv"
    if suffix == ".json":
        return "application/json"
    if suffix in {".yaml", ".yml"}:
        return "text/yaml"
    if suffix in {".txt", ".log", ".md", ".xml", ".ini", ".cfg", ".conf"}:
        return "text/plain"
    return "application/octet-stream"


def index_simulation_data(job_id: str, session: str | None = "latest") -> dict:
    root = current_artifact_dir(_job_root(job_id)) / "results" / "simulation_data"
    selected_session, session_path = _select_session(root, session)
    data_files = _iter_data_files(session_path)

    available_days: set[str] = set()
    for file in data_files:
        _extract_available_days(file, available_days)

    return {
        "root_path": str(session_path),
        "session": selected_session,
        "files": [path.relative_to(session_path).as_posix() for path in data_files],
        "available_days": sorted(available_days),
    }


def read_simulation_data_file(
    job_id: str, relative_path: str, session: str | None = "latest", representation: str = "original",
) -> tuple[bytes, str]:
    rel = _normalise_relative_path(relative_path)
    job_root = _job_root(job_id)
    if not job_root.exists() or not job_root.is_dir():
        raise HTTPException(status_code=404, detail="No job data found for this job")

    session_path: Path | None = None
    artifact_root = current_artifact_dir(job_root)
    sim_root = artifact_root / "results" / "simulation_data"
    if sim_root.exists() and sim_root.is_dir():
        try:
            _, session_path = _select_session(sim_root, session)
        except HTTPException as exc:
            # Keep compatibility for regular session reads while allowing
            # non-simulation artifacts (e.g., bundle files) from job root.
            if not (exc.status_code == 404 and (not session or session == "latest")):
                raise

    target = None
    if session_path is not None:
        target = _resolve_target_within(session_path, rel)
    if target is None:
        target = _resolve_target_within(artifact_root, rel)
    if target is None and artifact_root != job_root and rel.parts[0] in {".worker", "attempts", "latest_attempt.json"}:
        target = _resolve_target_within(job_root, rel)
    if target is None:
        raise HTTPException(status_code=404, detail="Simulation data file not found")

    try:
        if representation == "csv" and target.suffix.lower() == ".parquet":
            with parquet.ParquetFile(target) as source, pa.BufferOutputStream() as buffer:
                with arrow_csv.CSVWriter(buffer, source.schema_arrow) as writer:
                    for batch in source.iter_batches():
                        writer.write_batch(batch)
                return buffer.getvalue().to_pybytes(), "text/csv"
        return target.read_bytes(), _media_type_for(target)
    except (OSError, pa.ArrowException) as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read file: {exc}")
