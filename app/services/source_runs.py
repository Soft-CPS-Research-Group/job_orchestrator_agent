"""Immutable code inputs for explicitly capable execution workers."""
import hashlib
import os
import re
import tempfile
from pathlib import Path

from fastapi import HTTPException

from app.config import settings
from app.services import execution_images

CAPABILITY = "algorithms_source_v1"
MAX_BYTES = 32 * 1024**2


def authorize(principal):
    if not principal.get("operator"):
        raise HTTPException(403, "Source submissions require an execution operator")


def checksum(value):
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", value):
        raise HTTPException(422, "Invalid source bundle identifier")
    return value[7:]


def location(principal, namespace, bundle_id):
    scope = hashlib.sha256((principal["id"] + "\0" + namespace).encode()).hexdigest()
    return Path(settings.JOBS_DIR).parent / ".execution-sources" / scope / (checksum(bundle_id) + ".zip")


async def store(path, expected, request):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temporary:
        staged = Path(temporary.name)
        try:
            digest = hashlib.sha256()
            size = 0
            async for block in request.stream():
                size += len(block)
                if size > MAX_BYTES:
                    raise HTTPException(413, "Source snapshot too large")
                temporary.write(block)
                digest.update(block)
            if digest.hexdigest() != expected:
                raise HTTPException(422, "Source digest mismatch")
            temporary.flush()
            os.fsync(temporary.fileno())
            os.chmod(staged, 0o444)
            os.replace(staged, path)
        finally:
            staged.unlink(missing_ok=True)


def ready(host):
    from app.services import job_service
    item = job_service.get_hosts()["hosts"].get(host, {})
    if (not item.get("online") or CAPABILITY not in item.get("info", {}).get("capabilities", [])):
        raise HTTPException(422, "Destination cannot execute source snapshots")


def resolve_image(host, tag):
    from app.services import job_service
    ready(host)
    image, _ = job_service._resolve_job_image_for_worker(host, tag)
    ref = execution_images.resolve(image)
    if not ref:
        raise HTTPException(422, "Compatible image not found")
    return ref


def dispatch_input(principal, namespace, bundle_id, image_ref):
    repository = settings.JOB_IMAGE_REPOSITORY.strip("/")
    if not re.fullmatch(re.escape(repository) + r"@sha256:[a-f0-9]{64}", image_ref):
        raise HTTPException(422, "Image is outside the execution repository")
    path = location(principal, namespace, bundle_id)
    if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != checksum(bundle_id):
        raise HTTPException(409, "Source snapshot unavailable")
    return {"id": bundle_id, "path": path.relative_to(Path(settings.JOBS_DIR).parent).as_posix(),
            "image_ref": image_ref}
