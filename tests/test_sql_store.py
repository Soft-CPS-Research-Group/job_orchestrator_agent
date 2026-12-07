import json
import time
import pytest
from app.config import settings
from app.utils import sql_store,job_utils
from app.migrate_store import migrate

@pytest.fixture
def sql(tmp_path,monkeypatch):
    monkeypatch.setattr(settings,'JOB_DATABASE_URL','sqlite:///'+str(tmp_path/'state.db'))
    sql_store.initialize();return tmp_path

def test_registry_preserves_payload_and_scope(sql):
    payload={'status':'running','workspace_id':'community:one','attempt_number':3,'details':{'a':1}}
    job_utils.save_job('a',payload)
    assert job_utils.load_jobs()=={'a':payload}
    assert job_utils.load_job('a') == payload
    assert job_utils.load_job('missing') is None
    assert job_utils.load_jobs('community:one', {'a', 'missing'}) == {'a': payload}
    assert job_utils.load_jobs('laboratory', {'a'}) == {}

def test_claim_is_reserved_until_ack_and_stale_claim_recovers(sql):
    job_utils.enqueue_job({'job_id':'a','preferred_host':'server','require_host':True})
    assert job_utils.agent_pop_next_job('wrong') is None
    assert job_utils.agent_pop_next_job('server')['job_id']=='a'
    assert job_utils.agent_pop_next_job('server') is None
    with sql_store.engine().begin() as c:
        c.execute(sql_store.queue.update().values(claimed_at=time.time()-settings.QUEUE_CLAIM_TTL-1))
    assert job_utils.agent_pop_next_job('server')['job_id']=='a'
    assert job_utils.remove_from_queue('a')
    assert job_utils.agent_pop_next_job('server') is None

def test_rejected_worker_does_not_consume_queue(sql):
    job_utils.enqueue_job({'job_id':'a'})
    assert job_utils.agent_pop_next_job('server',lambda _:False) is None
    assert job_utils.agent_pop_next_job('server',lambda _:True)['job_id']=='a'

def test_import_is_idempotent_and_refuses_conflicts(sql):
    (sql/'queue').mkdir();(sql/'jobs').mkdir()
    (sql/'job_track.json').write_text(json.dumps({'a':{'status':'finished'}}))
    assert migrate(sql)['jobs']==1
    assert job_utils.load_jobs()=={}
    migrate(sql,True);migrate(sql,True)
    assert len(job_utils.load_jobs())==1
    job_utils.save_job('a',{'status':'running'})
    with pytest.raises(ValueError,match='Conflicting'):migrate(sql,True)
    assert job_utils.load_jobs()['a']['status']=='running'


def test_sql_failure_never_falls_back_to_stale_memory(sql,monkeypatch):
    from app.services import job_service
    def unavailable():raise ConnectionError('database unavailable')
    monkeypatch.setattr(job_utils,'load_jobs',unavailable)
    with pytest.raises(ConnectionError):job_service._refresh_jobs()


def test_empty_sql_requires_explicit_legacy_migration(sql,monkeypatch):
    path=sql/'job_track.json';path.write_text('{"old-job": {"status": "finished"}}')
    monkeypatch.setattr(settings,'JOB_TRACK_FILE',str(path))
    with pytest.raises(RuntimeError,match='run the migration'):job_utils.ensure_directories()


def test_workspace_listing_reads_registry_once(sql,monkeypatch):
    from app.services import job_service
    for jid,wid in [('one','laboratory'),('two','community:one')]:
        job_utils.save_job(jid,{'status':'finished','workspace_id':wid})
    calls=[];original=job_utils.load_jobs
    def counted():calls.append(True);return original()
    monkeypatch.setattr(job_utils,'load_jobs',counted)
    assert [j['job_id'] for j in job_service.list_jobs('community:one')]==['two']
    assert len(calls)==1


def test_host_snapshot_reads_only_active_registry_rows(sql, monkeypatch):
    from app.services import job_service

    monkeypatch.setattr(settings, 'JOBS_DIR', str(sql))
    monkeypatch.setattr(settings, 'AVAILABLE_HOSTS', ['worker'])
    monkeypatch.setattr(settings, 'STALE_RECONCILIATION_INTERVAL', 15)
    for job_id in ('one', 'two', 'three'):
        job_utils.save_job(job_id, {'status': 'running', 'target_host': 'worker'})
    job_utils.save_job('old', {'status': 'finished', 'target_host': 'worker'})
    calls = []
    original = job_utils.load_jobs

    def counted(**filters):
        rows = original(**filters)
        calls.append(set(rows))
        return rows

    monkeypatch.setattr(job_utils, 'load_jobs', counted)
    def unexpected_reconciliation():
        pytest.fail("The hosts endpoint must not wait for scheduled reconciliation")

    monkeypatch.setattr(job_service, '_mark_stale_jobs', unexpected_reconciliation)
    worker = job_service.get_hosts()['hosts']['worker']
    assert set(worker['active_job_ids']) == {'one', 'two', 'three'}
    assert calls == [{'one', 'two', 'three'}]


def test_job_info_looks_up_only_the_selected_job(sql, monkeypatch):
    from app.services import job_service

    monkeypatch.setattr(settings, 'JOBS_DIR', str(sql))
    monkeypatch.setattr(settings, 'STALE_RECONCILIATION_INTERVAL', 15)
    job_utils.save_job('one', {'status': 'finished', 'submitted_by': 'Alice'})
    job_dir = sql / 'one'
    job_dir.mkdir()
    (job_dir / 'job_info.json').write_text('{"job_name": "Historical run"}')

    def fail_bulk_read(*args, **kwargs):
        pytest.fail("Job info must use the single-job lookup")

    monkeypatch.setattr(job_utils, 'load_jobs', fail_bulk_read)
    info = job_service.get_job_info('one')
    assert info['job_name'] == 'Historical run'
    assert info['submitted_by'] == 'Alice'


def test_scoped_sql_queue_cleanup_preserves_other_workspaces_and_live_claims(sql,monkeypatch):
    from app.services import job_service
    for jid,wid,status in [('own','community:one','finished'),('foreign','community:two','finished'),('waiting','community:one','queued'),('claimed','community:one','finished')]:
        job_utils.save_job(jid,{'workspace_id':wid,'status':status});job_utils.enqueue_job({'job_id':jid})
    with sql_store.engine().begin() as c:
        c.execute(sql_store.queue.update().where(sql_store.queue.c.job_id=='claimed').values(claimed_by='worker',claimed_at=time.time()))
    monkeypatch.setattr(job_service,'_read_status_file',lambda _:None)
    assert job_service.ops_cleanup_queue(False,'community:one')['removed']==['own']
    with sql_store.engine().connect() as c:
        assert set(c.scalars(sql_store.select(sql_store.queue.c.job_id)))=={'foreign','waiting','claimed'}
