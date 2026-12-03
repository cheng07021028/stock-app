from pathlib import Path
from datetime import datetime, timezone
from threading import Barrier
import subprocess
import pytest
from tools import h258r29_prepare as p
import godpick_h250r6_monitor as m


def test_restore_prefetch_overlap_then_verified_merge(tmp_path):
    barrier=Barrier(2,timeout=3);events=[]
    def restore(root):barrier.wait();events.append('restore')
    def fetch(root,d):barrier.wait();events.append('prefetch');return d/'artifact'
    def merge(root,a):assert set(events)=={'restore','prefetch'};events.append('merge')
    p.prepare(tmp_path,restore_fn=restore,prefetch_fn=fetch,merge_fn=merge)
    assert events[-1]=='merge'


def test_restore_fail_closed(tmp_path):
    def restore(root):raise RuntimeError('bad restore')
    with pytest.raises(RuntimeError):p.prepare(tmp_path,restore_fn=restore,prefetch_fn=lambda *a:tmp_path,merge_fn=lambda *a:pytest.fail('must not merge'))


def test_prefetch_optional_and_merge_failure(tmp_path):
    def fail(*a):raise ValueError('source absent')
    p.prepare(tmp_path,restore_fn=lambda *a:None,prefetch_fn=fail,merge_fn=lambda *a:pytest.fail('must not merge'))
    p.prepare(tmp_path,restore_fn=lambda *a:None,prefetch_fn=lambda *a:tmp_path,merge_fn=fail)


def test_public_credentials_excluded_and_budget(tmp_path):
    env=p.public_env({'PATH':'x','GITHUB_TOKEN':'secret','FINMIND_TOKEN':'secret','FIREBASE_PRIVATE_KEY':'secret','GITHUB_RUN_ID':'123','GIT_CONFIG_COUNT':'1'})
    assert env['GITHUB_RUN_ID']=='123' and not set(env)&{'GITHUB_TOKEN','FINMIND_TOKEN','FIREBASE_PRIVATE_KEY','GIT_CONFIG_COUNT'}
    calls=[]
    def fail(args,**kw):calls.append(kw);raise subprocess.TimeoutExpired(args,kw['timeout'])
    assert p.prefetch(tmp_path,tmp_path,runner=fail) is None
    assert 0<calls[0]['timeout']<=p.PUBLIC_BUDGET


def test_step_timing_is_not_business_count():
    now=datetime(2026,12,3,7,2,tzinfo=timezone.utc)
    snap={'available':True,'status':'in_progress','phase':'Run actions/setup-python@v5','phase_started':'2026-12-03T06:58:00Z','run_created':'2026-12-03T06:52:00Z','phase_job':'direct','step_total':9,'step_done':2}
    text=m.startup_detail(snap,now)
    assert '10分0秒' in text and '4分0秒' in text and '2/9' in text and '非14項業務進度' in text
    assert '延遲' in text
    assert m.elapsed_seconds('2026-12-03T08:00:00Z',now) is None
    assert m.elapsed_seconds('2026-12-03T06:58:00',now) is None


def test_snapshot_prefers_actual_writer():
    rid='20261203-'+'a'*32
    class API:
        def get(self,path,**kw):
            if path.endswith('/jobs'):return {'jobs':[{'name':'R24 public prefetch (no business write lock)','status':'in_progress','steps':[{'name':'old phase','status':'in_progress'}]},{'name':'direct','status':'in_progress','steps':[{'name':'Execute exact direct request and verify permanent results','status':'in_progress','started_at':'2026-12-03T07:00:00Z'}]}]},''
            return {'id':123,'run_attempt':1,'path':m.DIRECT_WORKFLOW,'event':'workflow_dispatch','display_title':'Direct | force_enabled_jobs | '+rid,'status':'in_progress'},''
        def read_json(self,*a):return None,'HTTP 404'
    snap=m.snapshot(API(),'123')
    assert snap['phase_job']=='direct' and snap['phase'].startswith('Execute exact') and snap['phase_started']=='2026-12-03T07:00:00Z'
