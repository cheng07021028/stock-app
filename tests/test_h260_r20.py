"""R20 replay of receipt contention, verified zero activity, and stale checkout."""
import base64,gzip,hashlib,json,os
from copy import deepcopy
from datetime import datetime
from unittest.mock import patch
from types import SimpleNamespace
import pytest
import godpick_h249_queue as q
from test_h259_r7h1_return_receipt import execute
from test_h249_queue import MemoryHTTP,NOW,IDENTITY
import godpick_h206_market_gap as h206
import godpick_h190_market_archive as ar
from godpick_h259r12_research_audit import market_review,current_audit
from godpick_h259r14_closed_loop import apply_audit
from test_h259r12_research_audit import arc,row,NOW as AUDIT_NOW
from test_h260_r19 import receipt
DAY='2026-12-22'; CLOCK=datetime.fromisoformat(DAY+'T21:30:00+08:00')

@pytest.mark.parametrize('conflicts',[8,12,19])
def test_return_only_recovers_multiple_cas_windows(conflicts):
    http=MemoryHTTP();calls=[]
    def invoke():calls.append(1);http.conflicts=conflicts;return {'ok':True,'message':'done'}
    result,doc=execute(http,invoke)
    assert result['ok'] and calls==[1] and len(doc['attempts'])==1
    assert doc['attempts'][0]['status']=='SUCCESS'

@pytest.mark.parametrize('message,should_retry',[('H249 write HTTP 503',True),('H249 read HTTP 502',True),('H249 transport Timeout',True),('H249 write HTTP 403',False),('H249 write HTTP 422; validation or repository rule; review',False),('H249 write HTTP 429',False),('H249 journal ownership lost',False)])
def test_return_retry_allowlist(message,should_retry):
    calls=[]
    def call():
        calls.append(1)
        if len(calls)==1:raise q.GuardError(message)
        return True
    with patch.object(q.time,'sleep'):
        if should_retry:assert q._return_receipt_retry(call)
        else:
            with pytest.raises(q.GuardError):q._return_receipt_retry(call)
    assert len(calls)==(2 if should_retry else 1)

def snapshot(status='PARTIAL_OR_STALE',day=DAY):
    return {'version':h206.VERSION,'day':day,'expected_day':day,'asof':day+'T20:58:42+08:00','previous_day':'2026-12-21','status':status,'trade_authority_changed':False,'errors':[],'coverage':{'TWSE':{'主檔一般股':1083,'雙日有價':1068,'雙日覆蓋率%':98.61},'TPEX':{'主檔一般股':883,'雙日有價':824,'雙日覆蓋率%':93.32}}}
def response(b,*,bad_blob=False,bad_seal=False):
    sealed=ar._seal(b)
    if bad_seal:sealed['sha256']='0'*64
    raw=gzip.compress(ar._bytes(sealed));sha=hashlib.sha1(b'blob '+str(len(raw)).encode()+b'\0'+raw).hexdigest()
    return SimpleNamespace(status_code=200,json=lambda:{'encoding':'base64','content':base64.b64encode(raw).decode(),'size':len(raw),'sha':('0'*40 if bad_blob else sha)})

@pytest.mark.parametrize('mode',['partial','ready','wrongday','future','bad_blob','bad_seal','false_ready','wrong_count','old','local_ready','not_worker','transport'])
def test_same_session_readonly_remote_report(monkeypatch,tmp_path,mode):
    for k,v in {'GITHUB_ACTIONS':'true','GITHUB_REPO_OWNER':'owner','GITHUB_REPO_NAME':'repo','GITHUB_TOKEN':'fake'}.items():monkeypatch.setenv(k,v)
    b=snapshot();local=snapshot(day='2026-12-21');expected='REMOTE_MAIN_VERIFIED' if mode in ('partial','ready') else 'REMOTE_UNVERIFIED'
    if mode=='ready':b['status']='MARKET_READY';b['coverage']['TPEX'].update(雙日有價=839,**{'雙日覆蓋率%':95.02})
    elif mode=='wrongday':b['day']='2026-12-21'
    elif mode=='future':b['asof']=DAY+'T23:00:00+08:00'
    elif mode=='false_ready':b['status']='MARKET_READY'
    elif mode=='wrong_count':b['coverage']['TPEX']['雙日覆蓋率%']=95
    elif mode=='old':local=snapshot();local['asof']=DAY+'T21:00:00+08:00';expected='LOCAL_NEWER'
    elif mode=='local_ready':local=snapshot('MARKET_READY');local['coverage']['TPEX'].update(雙日有價=839,**{'雙日覆蓋率%':95.02});expected='LOCAL'
    elif mode=='not_worker':monkeypatch.delenv('GITHUB_ACTIONS');expected='LOCAL'
    elif mode=='transport':expected='REMOTE_UNVERIFIED'
    calls=[]
    def get(url,**kw):
        calls.append((url,kw));assert kw['params']=={'ref':'main'} and kw['allow_redirects'] is False
        if mode=='transport':raise TimeoutError()
        return response(b,bad_blob=mode=='bad_blob',bad_seal=mode=='bad_seal')
    got,src=h206.latest_worker_snapshot(local,DAY,CLOCK,http=SimpleNamespace(get=get))
    assert src==expected and got==(b if src=='REMOTE_MAIN_VERIFIED' else local)
    assert len(calls)==(0 if mode in ('not_worker','local_ready') else 1)
    assert not list(tmp_path.iterdir())

def test_market_review_uses_latest_verified_remote_without_waiving_threshold(monkeypatch,tmp_path):
    monkeypatch.setattr(h206,'load',lambda *a:snapshot(day='2026-12-21'))
    monkeypatch.setattr(h206,'latest_worker_snapshot',lambda *a:(snapshot(),'REMOTE_MAIN_VERIFIED'))
    r=market_review(tmp_path,now=CLOCK,latest=DAY,refresh_worker=True)
    assert r['snapshot_day']==DAY and r['snapshot_source']=='REMOTE_MAIN_VERIFIED' and r['status']=='STALE_OR_PENDING'
    assert r['coverage']['TPEX']['雙日有價']==824

@pytest.mark.parametrize('mode',['verified','wrong_code','positive','duplicate','legacy','missing_partition'])
def test_zero_activity_is_independent_diagnostic_not_price(tmp_path,mode):
    a=arc(['2026-12-14']);p=receipt();p.update(code='2330',day='2026-12-14',monthly_observed_at='2026-12-14T19:00:00+08:00',daily_observed_at='2026-12-14T19:00:00+08:00');p['daily_activity']['code']='2330'
    if mode=='wrong_code':p['code']='8467'
    elif mode=='positive':p['daily_activity']['reported_trades']=1
    elif mode=='legacy':p.pop('daily_report_sha256')
    elif mode=='missing_partition':a.markets['TWSE'].pop('2026-12-14')
    d={'version':'H250R10_DIAGNOSTIC_V1','state':'QUOTE_PENDING','source_review':[p,p] if mode=='duplicate' else [p]}
    r=row(**{'H250R10_N日缺口':json.dumps(d)});before=deepcopy(r)
    audit=current_audit([r],tmp_path,now=AUDIT_NOW,archive=a)
    assert audit['due_zero_activity_periods']==(1 if mode=='verified' else 0)
    assert audit['due_missing_periods']==audit['due_zero_activity_periods']+audit['due_other_pending_periods']
    assert audit['rows'][0]['T+5']=='QUOTE_PENDING' and r==before


def test_diagnostics_do_not_clear_real_warning():
    from godpick_h250r6_monitor import safe_tracking_message
    base={'ok':True,'warning':True,'message':'AI績效回饋/每日學習重建 已重建｜權威紀錄 82 筆｜H259-R7 可信回饋 0 筆／經驗樣本 0 筆／GitHub保存 VERIFIED'}
    audit={'status':'PENDING','issues':['N_DAY_EVIDENCE_PENDING','H206_PENDING'],'current_audit':{'due_missing_periods':1,'due_zero_activity_periods':1,'due_other_pending_periods':0},'market_review':{'snapshot_source':'REMOTE_MAIN_VERIFIED','snapshot_day':DAY,'expected_day':DAY}}
    x=apply_audit(base,audit)
    assert x['warning'] and 'H260R20 NDAY zero_no_price 1 other_pending 0' in x['message']
    assert 'H260R20 H206_SOURCE REMOTE_MAIN_VERIFIED' in safe_tracking_message('feedback_learning',x['message'])

@pytest.mark.parametrize('mode',['ready','raw_pending','market_pending','unknown_period','wrong_day','inconsistent'])
def test_two_dependencies_recheck_only_after_both_verified(monkeypatch,tmp_path,mode):
    import godpick_h260_r18_evidence as ev
    import godpick_h248_retry_policy as retry
    import godpick_h259r14_closed_loop as deps
    import godpick_h259r12_research_audit as review
    from test_h260_r18 import learning,NOW as RECHECK_NOW,SLOT,DAY as EVIDENCE_DAY
    r=learning();a=r['details']['h259r14_dependencies']
    a.update(issues=['N_DAY_EVIDENCE_PENDING','H206_PENDING'],raw_ready=False,current_audit={'status':'AUDITED','calendar':{'latest':EVIDENCE_DAY},'due_missing_periods':1,'unknown_periods':0})
    if mode=='unknown_period':a['current_audit']['unknown_periods']=1
    elif mode=='wrong_day':a['current_audit']['calendar']['latest']='2026-12-18'
    elif mode=='inconsistent':a['current_audit']['due_missing_periods']=0
    r=ev.annotate_learning(r);wait=ev.learning_wait_receipt(r)
    if mode in ('unknown_period','wrong_day','inconsistent'):
        assert not wait and not r.get('retry_pending');return
    assert r['warning'] and r['retry_pending'] and wait['scope']=='H206_AND_NDAY_VERIFIED_LEARNING_RECHECK'
    js={};retry.record_result('feedback_learning',js,r,{'status':'WARNING','finished_at':'2026-12-22T15:10:00+08:00','batch_id':'123.1'},SLOT)
    js.update(last_status='WARNING',last_slot='2026-12-22 15:00',retry_pending=True)
    monkeypatch.setattr(deps,'archive_status',lambda *a:{'paired_ready':True,'latest':EVIDENCE_DAY})
    monkeypatch.setattr(review,'market_review',lambda *a,**kw:{'status':'COVERAGE_PENDING' if mode=='market_pending' else 'SEALED_RESEARCH_ONLY','snapshot_day':EVIDENCE_DAY,'snapshot_asof':'2026-12-22T15:25:00+08:00'})
    calls=[];monkeypatch.setattr(ev,'current_raw_ready',lambda *a:(calls.append(1) or mode!='raw_pending'))
    assert ev.ready_for_recheck(tmp_path,js,SLOT,RECHECK_NOW) is (mode=='ready')
    assert calls==([] if mode=='market_pending' else [1])


def test_manual_return_retries_same_event_without_restart():
    from godpick_h258r13_direct import durable_job_event
    http=MemoryHTTP();store=q.Store('fake-token','owner','repo',http=http)
    r=q.enqueue(store,'macro_full',NOW)[0];q.claim(store,r['id'],'macro_full',IDENTITY,NOW)
    durable_job_event(store,r['id'],IDENTITY,'macro_full','STARTED')
    http.conflicts=15
    with patch.object(q.time,'sleep'):
        assert durable_job_event(store,r['id'],IDENTITY,'macro_full','RETURNED',result={'ok':True})
    d=q.request_view(store,r['id'])['jobs']['macro_full'];assert d['state']=='RETURNED' and d['status']=='SUCCESS'
