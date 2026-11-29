import sys, types, time
from unittest.mock import Mock
import pytest
if 'streamlit' not in sys.modules:
    sys.modules['streamlit']=types.SimpleNamespace(secrets={})
import godpick_h241_github_records as h
import godpick_persistence_service as p
import godpick_h248_retry_policy as policy
import godpick_auto_scheduler as sched

class Resp:
    def __init__(self, code, msg='', headers=None):
        self.status_code=code; self.headers=headers or {}; self.msg=msg
    def json(self):return {'message':self.msg}

@pytest.fixture(autouse=True)
def config(monkeypatch):
    cfg={'token':'do-not-display','owner':'owner','repo':'repo','branch':'runtime-data'}
    monkeypatch.setattr(p,'github_config',lambda:cfg)
    monkeypatch.setattr(h,'_RATE_UNTIL',{})
    monkeypatch.setattr(p,'_github_url',lambda path:path)
    return cfg

@pytest.mark.parametrize('code,msg,headers,expected',[
 (403,'permission denied do-not-display',{},'PERMISSION_DENIED'),
 (403,'secondary rate limit',{'Retry-After':'120'},'SECONDARY_RATE_LIMIT'),
 (403,'rate limit',{'X-RateLimit-Remaining':'0'},'PRIMARY_RATE_LIMIT'),
 (429,'',{},'RATE_LIMIT'),
 (403,'protected branch',{},'REPOSITORY_RULE'),
 (403,'',{},'FORBIDDEN_UNCLASSIFIED'),
 (401,'bad credentials',{},'AUTH_INVALID'),
 (422,'GH013 repository rule',{},'REPOSITORY_RULE')])
def test_denial(code,msg,headers,expected,config):
    out=h._http_failure(Resp(code,msg,headers),config)
    assert expected in out and 'do-not-display' not in out
    assert bool(h.write_gate()) == (expected in h._RATE_CODES)

def test_rate_limit_prevents_second_write(monkeypatch):
    put=Mock(return_value=Resp(403,'secondary rate limit',{'Retry-After':'120'}));monkeypatch.setattr(p.requests,'put',put)
    assert not h._put_immutable('p',{})[0]
    assert not h._put_immutable('q',{})[0]
    assert put.call_count==1 and h._RATE_UNTIL[h._scope(p.github_config())]>time.monotonic()+110

def test_cooldown_expiry(monkeypatch,config):
    h._RATE_UNTIL[h._scope(config)]=time.monotonic()-1
    assert not h.write_gate()

def test_wrong_branch(config,monkeypatch):
    config['branch']='main';put=Mock();monkeypatch.setattr(p.requests,'put',put)
    assert not h._put_immutable('p',{})[0] and not h._cas({},'sha',{})[0] and put.call_count==0

def test_cas_rate_never_retries(monkeypatch):
    put=Mock(return_value=Resp(429));monkeypatch.setattr(p.requests,'put',put)
    head=Mock();monkeypatch.setattr(h,'_head',head)
    ok,msg=h._cas({},'sha',{})
    assert not ok and 'RATE_LIMIT' in msg and put.call_count==1 and head.call_count==0

def test_immutable_503_retry_requires_absence(monkeypatch):
    put=Mock(side_effect=[Resp(503),Resp(201)]);monkeypatch.setattr(p.requests,'put',put);monkeypatch.setattr(p,'read_github_json',lambda *a:(None,'404 not found'));monkeypatch.setattr(h.time,'sleep',lambda x:None)
    assert h._put_immutable('p',{})[0] and put.call_count==2

def test_immutable_503_never_overwrite_other_content(monkeypatch):
    put=Mock(return_value=Resp(503));monkeypatch.setattr(p.requests,'put',put);monkeypatch.setattr(p,'read_github_json',lambda *a:({'different':1},'ok'))
    assert not h._put_immutable('p',{})[0] and put.call_count==1

def test_scheduler_classifies_and_breaks_only_explicit_remote():
    result={'ok':False,'message':'遠端未確認','details':{'sync_messages':['H250R12 HTTP 403｜SECONDARY_RATE_LIMIT：服務限制']}}
    assert policy.classify('recommend_list_hits',result)['code']=='REMOTE_RATE_LIMIT'
    assert sched._h1533_remote_failure('recommend_list_hits',result)
    assert not sched._h1533_remote_failure('stock_master',result)
    assert not sched._h1533_remote_failure('recommend_list_hits',{'ok':False,'message':'行情不足'})

def test_old_generic_429_still_transient_for_market_source():
    assert policy.classify('stock_master',{'ok':False,'message':'HTTP 429'})['code']=='TRANSIENT'

def test_worker_does_not_replay_mutation(monkeypatch):
    job='recommend_list_hits';handler=Mock(return_value={'ok':False,'message':'H250R12 HTTP 403｜PERMISSION_DENIED：拒絕'})
    monkeypatch.setitem(sys.modules,'godpick_auto_update_tasks',types.SimpleNamespace(TASK_HANDLERS={job:handler}));monkeypatch.setattr(sched,'_touch_lock',lambda *a:None)
    result=sched._execute_one(job,{'options':{'scheduler_immediate_retries':1}},{});assert not result['ok'] and handler.call_count==1

def test_three_tasks_stop_before_authority_or_calculation(monkeypatch):
    import godpick_h250r7_tracking as tracking
    fail=Mock(side_effect=AssertionError('must not calculate'))
    monkeypatch.setattr(h,'write_gate',lambda:'H250R12 RATE_LIMIT：冷卻')
    monkeypatch.setattr(h,'ensure',fail)
    monkeypatch.setattr(tracking,'load_archive',fail)
    monkeypatch.setitem(sys.modules,'godpick_auto_update_tasks',types.SimpleNamespace(_report=lambda ok,message,**kw:dict(ok=ok,message=message,**kw)))
    for kind in tracking.TASKS:
        result=tracking.task(kind,r10=True)
        assert not result['ok'] and result['details']['confirmed']==0 and 'RATE_LIMIT' in result['message']
    assert fail.call_count==0
