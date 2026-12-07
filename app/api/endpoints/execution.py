"""Version 1 execution API. Community semantics remain entirely in the client."""
from typing import Any
from pathlib import Path
import hashlib
from uuid import UUID

from app.services import result_retention, source_runs

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import FileResponse
from pydantic import BaseModel, ConfigDict, Field
from starlette.concurrency import run_in_threadpool

from app.api.endpoints import jobs, ops, simulation_data
from app.models.job import JobLaunchRequest
from app.services import execution_auth as auth, execution_inputs as inputs, job_service
from app.utils import job_utils
from app.config import settings


class InputReference(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class RegisterInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    relative_path: str
    sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class Submission(BaseModel):
    model_config = ConfigDict(extra="forbid")
    namespace: str = Field(min_length=1, max_length=100)
    idempotency_key: str = Field(min_length=8, max_length=160)
    config: dict[str, Any]
    source: dict[str, Any] = Field(default_factory=dict)
    inputs: list[InputReference] = Field(default_factory=list)
    target_host: str | None = None
    target_worker_profile: str | None = None
    image_tag: str | None = None
    job_name: str | None = None
    submitted_by: str | None = None
    deucalion_options: dict | None = None
    source_bundle_id: str | None = None
    source_image_ref: str | None = None


async def authorized(request: Request):
    principal = auth.client(request)
    job_id = request.path_params.get("job_id")
    if request.url.path.endswith(("/simulation-data/index", "/simulation-data/file")):
        job_id = (await request.json()).get('job_id')
    if job_id:
        await run_in_threadpool(auth.job, principal, job_id)
    if '/ops/workers/' in request.url.path and not principal.get('operator'):
        raise HTTPException(403, 'Worker administration requires operator access')
    return principal


router = APIRouter(prefix="/api/execution/v1", dependencies=[Depends(authorized)])


@router.put('/namespaces/{namespace}/source-bundles/{bundle_id}')
async def store_source(namespace: str, bundle_id: str, request: Request, principal=Depends(authorized)):
    auth.namespace(principal, namespace)
    source_runs.authorize(principal)
    path = source_runs.location(principal, namespace, bundle_id)
    await source_runs.store(path, source_runs.checksum(bundle_id), request)
    return {"source_bundle_id": bundle_id}


@router.get('/source-runtime')
def source_runtime(target_host: str, image_tag: str, principal=Depends(authorized)):
    source_runs.authorize(principal)
    return {"image_ref": source_runs.resolve_image(target_host, image_tag)}


@router.get('/jobs/{job_id}/source-execution')
def source_execution(job_id: str, principal=Depends(authorized)):
    meta = auth.job(principal, job_id)
    observed = meta.get('source_execution')
    if observed and observed.get('attempt') == meta.get('attempt_number'):
        return observed
    return None


@router.post('/inputs')
def register_input(body: RegisterInput, principal=Depends(authorized)):
    return inputs.register(principal, body.relative_path, body.sha256)


@router.post('/jobs')
async def submit(body: Submission, principal=Depends(authorized)):
    namespace = auth.namespace(principal, body.namespace)
    names = [inputs.verify(principal, reference.model_dump()) for reference in body.inputs]
    inputs.validate_config(body.config, names)
    payload = body.model_dump(exclude={'namespace', 'source', 'inputs', 'source_bundle_id', 'source_image_ref'})
    payload.update(workspace_id=namespace, execution={
        'client_id': principal['id'], 'namespace': namespace,
        'source': body.source, 'inputs': [ref.model_dump() for ref in body.inputs],
    })
    if body.source_bundle_id is not None or body.source_image_ref is not None:
        source_runs.authorize(principal)
        if not all((body.target_host, body.image_tag, body.source_bundle_id, body.source_image_ref)):
            raise HTTPException(422, 'Incomplete source execution request')
        payload['execution']['source_bundle'] = source_runs.dispatch_input(
            principal, namespace, body.source_bundle_id, body.source_image_ref)
        payload['execution']['images'] = {body.target_host: body.source_image_ref}
    return await job_service.launch_simulation(JobLaunchRequest.model_validate(payload))


@router.get('/jobs')
def list_jobs(
    workspace_id: str | None = None,
    job_ids: str | None = Query(None, min_length=1, max_length=5049),
    principal=Depends(authorized),
):
    if workspace_id is not None:
        auth.namespace(principal, workspace_id)
    selected_ids = None
    if job_ids is not None:
        ids = job_ids.split(",")
        if len(ids) > 50 or any(not 1 <= len(job_id) <= 100 for job_id in ids):
            raise HTTPException(422, "Send up to 50 non-empty job IDs")
        selected_ids = set(ids)
    return job_service.list_jobs(
        workspace_id, job_ids=selected_ids, include_job=lambda meta: auth.owns(principal, meta)
    )


@router.get('/jobs/index')
def jobs_index(workspace_id: str, principal=Depends(authorized)):
    auth.namespace(principal, workspace_id)
    return job_service.list_job_index(workspace_id, lambda meta: auth.owns(principal, meta))


@router.get('/queue')
def queue(workspace_id: str | None = None, principal=Depends(authorized)):
    if workspace_id is not None:
        auth.namespace(principal, workspace_id)
    result = []
    for row in job_service.list_queue():
        meta = job_service.jobs.get(row["job_id"], {})
        if not auth.owns(principal, meta):
            continue
        if workspace_id is not None:
            scope = (meta.get("execution") or {}).get("namespace") or meta.get("workspace_id") or "laboratory"
            if not meta or scope != workspace_id:
                continue
            row = {**row, "workspace_id": scope}
        result.append(row)
    return result


class QueueCleanup(BaseModel):
    workspace_id: str
    force: bool = False


@router.post('/ops/queue/cleanup')
def cleanup_queue(body: QueueCleanup, principal=Depends(authorized)):
    auth.namespace(principal, body.workspace_id)
    if body.force:
        raise HTTPException(400, 'Cancel individual jobs before cleaning the queue')
    job_service._refresh_jobs()
    removed = []
    for entry in job_utils.list_queue():
        meta = job_service.jobs.get(entry['job_id'], {})
        if not auth.owns(principal, meta) or meta.get('workspace_id', 'laboratory') != body.workspace_id:
            continue
        if job_service.get_status(entry['job_id'])['status'] not in {'queued', 'launching'}:
            if job_utils.remove_from_queue(entry['job_id']):
                removed.append(entry['job_id'])
    return {'removed': removed, 'count': len(removed)}


def artifact_path(job_id, relative):
    root = (Path(settings.JOBS_DIR) / job_id).resolve()
    path = root / relative
    if Path(relative).is_absolute() or '..' in Path(relative).parts or not path.resolve().is_relative_to(root):
        raise HTTPException(400, 'Invalid artifact path')
    if not Path(relative).parts or Path(relative).parts[0] not in {
        'bundle', 'results', 'progress', 'logs', 'checkpoints', 'onnx_models',
        'models', 'artifact_manifest.json', 'config.resolved.yaml',
    }:
        raise HTTPException(404, 'Artifact not found')
    if not path.is_file():
        raise HTTPException(404, 'Artifact not found')
    return path


@router.delete('/jobs/{job_id}/integration-results/{request_id}')
def release_results(job_id: UUID, request_id: UUID, principal=Depends(authorized)):
    return result_retention.release(str(job_id), str(request_id), principal)


@router.get('/artifacts/{job_id}')
def artifacts(job_id: str):
    root = Path(settings.JOBS_DIR) / job_id
    files = []
    candidates = [root / 'config.resolved.yaml', root / 'artifact_manifest.json']
    for folder in ('bundle', 'results', 'progress', 'logs', 'checkpoints', 'onnx_models', 'models'):
        candidates.extend((root / folder).rglob('*'))
    for candidate in sorted(candidates):
        if not candidate.is_file():
            continue
        relative = candidate.relative_to(root).as_posix()
        path = artifact_path(job_id, relative)
        checksum = hashlib.sha256()
        with path.open('rb') as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b''):
                checksum.update(block)
        files.append({'path': relative, 'size_bytes': path.stat().st_size, 'sha256': checksum.hexdigest()})
    return {'job_id': job_id, 'files': files}


@router.get('/artifacts/{job_id}/{relative:path}')
def artifact(job_id: str, relative: str):
    return FileResponse(artifact_path(job_id, relative))


# These execution handlers are shared with the old transport, with authorization
# applied before invocation. Catalog/folder/global destructive routes are excluded.
for source_router in (jobs.router, ops.router, simulation_data.router):
    for route in source_router.routes:
        if ('{job_id}' in route.path and not route.path.startswith('/job/')) or route.path in {
            '/job/{job_id}', '/hosts', '/job-images/versions',
            '/deucalion/partitions', '/deucalion/diagnostics',
            '/simulation-data/index', '/simulation-data/file',
            '/ops/workers/{worker_id}/authenticate',
        }:
            router.add_api_route(route.path, route.endpoint, methods=list(route.methods),
                                 response_model=route.response_model)
