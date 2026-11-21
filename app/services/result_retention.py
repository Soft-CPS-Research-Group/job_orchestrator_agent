"""Remove result directories for a confirmed integration run, preserving its job history."""
from pathlib import Path
import shutil

from fastapi import HTTPException

from app.config import settings
from app.services import execution_auth, job_service


def release(job_id, request_id, principal):
    root = Path(settings.JOBS_DIR).resolve() / job_id
    if root.is_symlink() or not root.is_dir():
        raise HTTPException(409, "Job storage unavailable")
    with job_service._job_state_lock(job_id):
        meta = execution_auth.job(principal, job_id)
        execution = meta.get("execution") or {}
        source = execution.get("source") or {}
        if not (execution.get("client_id") == "training"
                and meta.get("submitted_by") == "AI Training BAU"
                and source.get("bau_request_id") == request_id
                and source.get("community_id")
                and execution.get("namespace") == "community:" + source["community_id"]):
            raise HTTPException(409, "Job does not belong to this integration request")
        if meta.get("status") not in {"finished", "failed", "stopped", "canceled"}:
            raise HTTPException(409, "Job must be terminal")
        # Enumerate only the known layouts. Never follow a link to delete its target.
        paths = [root / "results", root / ".attempts/before-isolation/results"]
        attempts = root / ".attempts"
        if attempts.is_symlink():
            raise HTTPException(409, "Unexpected attempt layout")
        if attempts.is_dir():
            paths.extend(p / "jobs" / job_id / "results" for p in attempts.iterdir() if p.name.isdecimal())
        for p in paths:
            if p.parent.resolve() != p.parent:
                raise HTTPException(409, "Unexpected result parent")
        (root / ".results-released").touch()
        for p in paths:
            if p.is_symlink():
                p.unlink()
            elif p.is_dir():
                shutil.rmtree(p)
            elif p.exists():
                raise HTTPException(409, "Unexpected result layout")
        return {"job_id": job_id, "results_removed": True}
