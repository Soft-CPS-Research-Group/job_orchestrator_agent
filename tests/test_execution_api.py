import hashlib
import json
from pathlib import Path

import pytest

from test_api_jobs import api_client  # noqa: F401
from app.config import settings
from app.services import execution_inputs


@pytest.fixture
def execution(api_client, tmp_path, monkeypatch):
    source = tmp_path / 'source'
    (source / 'dataset').mkdir(parents=True)
    (source / 'dataset/schema.json').write_text('{"version":1}')
    clients = tmp_path / 'clients.json'
    clients.write_text(json.dumps({
        name: {'token_sha256': hashlib.sha256(name.encode()).hexdigest(),
               'namespaces': ['lab'], 'input_root': str(source)}
        for name in ('one', 'two')
    }))
    monkeypatch.setattr(settings, 'EXECUTION_CLIENTS_FILE', str(clients))
    monkeypatch.setattr(settings, 'JOB_EMAIL_NOTIFICATIONS_ENABLED', False)
    api_client.headers['Authorization'] = 'Bearer one'
    return api_client, source


def submit(client, **updates):
    body = {'namespace': 'lab', 'idempotency_key': 'same-logical-run',
            'config': {'metadata': {'experiment_name': 'standalone', 'run_name': 'test'}}}
    body.update(updates)
    return client.post('/api/execution/v1/jobs', json=body)


def test_generic_client_identity_isolated_and_legacy_cannot_bypass(execution):
    client, _ = execution
    first = submit(client)
    assert first.status_code == 200, first.text
    jid = first.json()['job_id']
    assert submit(client).json()['job_id'] == jid
    assert submit(client, namespace='foreign').status_code == 403
    assert submit(client, job_name='different').status_code == 409
    assert client.get('/api/execution/v1/status/' + jid).status_code == 200
    client.headers['Authorization'] = 'Bearer two'
    assert client.get('/api/execution/v1/jobs').json() == []
    assert client.get('/api/execution/v1/status/' + jid).status_code == 404
    assert client.post('/api/execution/v1/stop/' + jid).status_code == 404
    assert client.get('/job-info/' + jid).status_code == 404
    assert client.get('/jobs').json() == []
    assert submit(client).json()['job_id'] != jid
    del client.headers['Authorization']
    assert client.get('/api/execution/v1/jobs').status_code == 401
    assert client.get('/result/' + jid).status_code == 401
    # Existing worker control plane remains independent of client credentials.
    assert client.get('/api/agent/status/' + jid).status_code == 200


def test_filtered_queue_checks_workspace_and_client(execution):
    client, _ = execution
    own = submit(client).json()['job_id']
    client.headers['Authorization'] = 'Bearer two'
    assert submit(client).status_code == 200
    client.headers['Authorization'] = 'Bearer one'
    path = '/api/execution/v1/queue'
    assert client.get(path, params={'workspace_id': 'foreign'}).status_code == 403
    assert [(entry['job_id'], entry['workspace_id']) for entry in
            client.get(path, params={'workspace_id': 'lab'}).json()] == [(own, 'lab')]
    assert 'workspace_id' not in client.get(path).json()[0]


def test_job_index_and_batches_skip_artifacts_outside_the_selection(execution, monkeypatch):
    from app.services import job_service

    client, _ = execution
    first = submit(client, job_name="First").json()["job_id"]
    second = submit(client, idempotency_key="second-logical-run").json()["job_id"]
    client.headers["Authorization"] = "Bearer two"
    foreign = submit(client).json()["job_id"]
    client.headers["Authorization"] = "Bearer one"

    opened = []
    original = job_service._info_path

    def record(job_id):
        opened.append(job_id)
        return original(job_id)

    monkeypatch.setattr(job_service, "_info_path", record)
    path = "/api/execution/v1/jobs"
    assert client.get(path + "/index", params={"workspace_id": "foreign"}).status_code == 403
    index = client.get(path + "/index", params={"workspace_id": "lab"})
    assert index.status_code == 200
    assert {row["job_id"] for row in index.json()} == {first, second}
    assert next(row for row in index.json() if row["job_id"] == first)["job_info"]["job_name"] == "First"
    assert opened == []
    details = client.get(path, params={"workspace_id": "lab", "job_ids": f"{first},{foreign}"})
    assert details.status_code == 200
    assert [row["job_id"] for row in details.json()] == [first]
    assert opened == [first]


def test_inputs_are_verified_materialized_and_reject_traversal(execution):
    client, source = execution
    checksum = execution_inputs.digest(execution_inputs.inventory(source / 'dataset'))
    body = {'relative_path': 'dataset', 'sha256': checksum}
    response = client.post('/api/execution/v1/inputs', json=body)
    assert response.status_code == 200, response.text
    reference = response.json()
    config = {'simulator': {'dataset_name': reference['name'], 'dataset_path': reference['schema_path']}}
    assert submit(client, config=config, inputs=[{k: reference[k] for k in ('name', 'sha256')}]).status_code == 200
    (source / 'dataset/schema.json').write_text('changed after snapshot')
    target = Path(settings.DATASETS_DIR) / reference['name'] / 'schema.json'
    assert target.read_text() == '{"version":1}'
    assert client.post('/api/execution/v1/inputs', json=body).json() == reference
    assert submit(client, config={'simulator': {'dataset_path': '/etc/passwd'}}).status_code == 400
    for path in ('../dataset', '/etc', 'dataset/../dataset'):
        assert client.post('/api/execution/v1/inputs', json={**body, 'relative_path': path}).status_code == 400
    client.headers['Authorization'] = 'Bearer two'
    assert submit(client, config=config, inputs=[{k: reference[k] for k in ('name', 'sha256')}]).status_code == 403
    client.headers['Authorization'] = 'Bearer one'
    target.chmod(0o644)
    target.write_text('tampered')
    assert submit(client, config=config, inputs=[{k: reference[k] for k in ('name', 'sha256')}]).status_code == 409


def test_image_is_frozen_once_and_outputs_are_authorized(execution, monkeypatch):
    from app.services import execution_images, job_service
    client, _ = execution
    monkeypatch.setattr(settings, 'EXECUTION_PIN_IMAGES', True)
    pinned = 'calof/opeva_simulator@sha256:' + 'a' * 64
    calls = []
    def freeze(request):
        calls.append(request.image_tag)
        return {'server': pinned}
    monkeypatch.setattr(execution_images, 'freeze', freeze)
    jid = submit(client, target_host='server').json()['job_id']
    assert submit(client, target_host='server').json()['job_id'] == jid
    assert len(calls) == 1
    job_service._refresh_jobs()
    assert job_service.jobs[jid]['execution']['images'] == {'server': pinned}
    assert not job_service._can_dispatch_to_worker('other', {'job_id': jid})
    result = Path(settings.JOBS_DIR) / jid / 'results/result.json'
    result.parent.mkdir(parents=True, exist_ok=True)
    result.write_text('{"status":"finished"}')
    files = client.get('/api/execution/v1/artifacts/' + jid).json()['files']
    entry = next(row for row in files if row['path'] == 'results/result.json')
    assert entry['sha256'] == hashlib.sha256(result.read_bytes()).hexdigest()
    assert client.get('/api/execution/v1/artifacts/' + jid + '/results/result.json').status_code == 200
    client.headers['Authorization'] = 'Bearer two'
    assert client.get('/api/execution/v1/artifacts/' + jid).status_code == 404


def test_retention_is_scoped_and_removes_only_results(execution, monkeypatch):
    from uuid import uuid4
    from app.services import result_retention, execution_auth, job_service
    job, req = str(uuid4()), str(uuid4())
    root = Path(settings.JOBS_DIR) / job
    attempt = root / '.attempts/1/jobs' / job
    (attempt / 'results').mkdir(parents=True)
    (attempt / 'results/kpi.csv').touch()
    (root / 'results').symlink_to(attempt / 'results')
    (root / 'job_info.json').touch()
    meta = {'submitted_by': 'AI Training BAU', 'status': 'finished',
            'execution': {'namespace': 'community:demo', 'client_id': 'training',
                          'source': {'community_id': 'demo', 'bau_request_id': req}}}
    monkeypatch.setattr(execution_auth, 'job', lambda *args: meta)
    with pytest.raises(Exception, match='integration request'):
        result_retention.release(job, str(uuid4()), {})
    assert (root / 'results/kpi.csv').is_file()
    for _ in range(2):
        assert result_retention.release(job, req, {})['results_removed']
    assert not (attempt / 'results').exists()
    assert (root / 'job_info.json').exists()


def test_source_input_integrity_scope_and_worker_capability(execution, monkeypatch):
    from app.services import source_runs, job_service
    client, _ = execution
    blob = b'input from Training'
    bundle = 'sha256:' + hashlib.sha256(blob).hexdigest()
    base = '/api/execution/v1'
    endpoint = base + '/namespaces/lab/source-bundles/' + bundle
    assert client.put(endpoint, content=blob).status_code == 403
    clients = Path(settings.EXECUTION_CLIENTS_FILE)
    records = json.loads(clients.read_text())
    records['one']['operator'] = True
    clients.write_text(json.dumps(records))
    assert client.put(endpoint, content=b'changed').status_code == 422
    assert client.put(endpoint, content=blob).status_code == 200
    assert client.put(endpoint, content=blob).status_code == 200
    path = source_runs.location({'id': 'one'}, 'lab', bundle)
    assert path.read_bytes() == blob
    assert not source_runs.location({'id': 'two'}, 'lab', bundle).exists()
    monkeypatch.setattr(job_service, 'get_hosts', lambda: {'hosts': {'union': {'online': True, 'info': {}}}})
    assert client.get(base + '/source-runtime?target_host=union&image_tag=A').status_code == 422
