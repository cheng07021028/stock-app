from datetime import datetime,timedelta
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import hashlib,json,threading,subprocess
from types import SimpleNamespace
import pytest
import godpick_h249_queue as q
import godpick_h258r24_activity as activity
import godpick_h258r13_direct as direct
import godpick_h250r6_monitor as monitor
import godpick_h258_calendar as calendar
from tools import h258r24_prefetch as pref
from test_h249_queue import MemoryHTTP,NOW
from test_h258_calendar import HTTP,FRI,MON,dt

ID={'run':'123','attempt':'1','request_id':'20261127-'+'a'*32}

def queue(store,when=NOW,**kw):
    return q.enqueue(store,direct.MODE,when,route=direct.ROUTE,full_scope=True,**kw)

def test_coalesces_waiting_not_running_and_explicit_new():
    s=q.Store('t','o','r',http=MemoryHTTP());a,new=queue(s);assert new
    b,new=queue(s,coalesce_pending=True);assert not new and a['id']==b['id']
    assert q.claim(s,a['id'],direct.MODE,'123.1',NOW,route=direct.ROUTE)
    c,new=queue(s,coalesce_pending=True);assert new and c['id']!=a['id']
    d,new=queue(s,NOW+timedelta(minutes=5),coalesce_pending=True,active_pending=[c['id']]);assert not new and d['id']==c['id']
    e,new=queue(s);assert new and e['id']!=c['id']

def test_no_coalescing_old_orphan_or_expired_request():
    s=q.Store('t','o','r',http=MemoryHTTP());a,_=queue(s)
    b,new=queue(s,NOW+timedelta(minutes=3),coalesce_pending=True);assert new and b['id']!=a['id']
    c,new=queue(s,NOW+timedelta(days=1,seconds=5),coalesce_pending=True,active_pending=[a['id']]);assert new and c['id']!=a['id']

def test_cross_midnight_live_request_reused():
    s=q.Store('t','o','r',http=MemoryHTTP());a,_=queue(s,NOW.replace(hour=23))
    b,new=queue(s,NOW+timedelta(hours=5),coalesce_pending=True,active_pending=[a['id']]);assert not new and b['id']==a['id']

def test_coalesced_dispatch_does_not_send_second_actions(monkeypatch):
    s=q.Store('t','o','r',http=MemoryHTTP());monkeypatch.setattr(q,'clock',lambda:NOW);monkeypatch.setattr(q,'Store',lambda *a:s)
    monkeypatch.setattr(activity,'active_pending_ids',lambda store:())
    calls=[];monkeypatch.setattr(direct.requests,'post',lambda *a,**kw:(calls.append(kw) or SimpleNamespace(status_code=204)))
    a={};b={}
    for receipt in (a,b):assert direct.dispatch(token='t',owner='o',repo='r',full_scope=True,coalesce_pending=True,receipt=receipt)[0]
    assert a['request_id']==b['request_id'] and b['coalesced'] and len(calls)==1

def run(rid=123,request=ID['request_id'],**kw):
    return {'id':rid,'run_attempt':1,'head_branch':'main','event':'workflow_dispatch','status':'in_progress','path':'.github/workflows/'+activity.DIRECT,'display_title':activity.PREFIX+request,'created_at':'2026-11-27T12:00:00Z',**kw}

def test_exact_active_join_and_partial_visibility():
    class API:
        def get(self,p,**kw):
            if activity.CENTRAL in p:return None,'HTTP 403'
            return {'workflow_runs':[run(),run(456,head_branch='dev'),run(789,path='.github/workflows/other.yml'),run(321,display_title='unrelated')]},''
    row={'id':ID['request_id'],'owner':'123.1','route':'direct_r13','jobs':{'stock_master':{'state':'RETURNED'},'macro_full':{'state':'STARTED'}}}
    o=activity.overview(API(),[row]);assert o['partial'] and len(o['rows'])==1
    assert o['rows'][0]['returned']==1 and o['rows'][0]['running']==['macro_full']
    row['owner']='123.2';o=activity.overview(API(),[row]);assert o['rows'][0]['returned'] is None and not o['rows'][0]['claimed']

def test_preparation_never_counts_as_completed_business():
    s={'available':True,'run_id':'123','attempt':'1','status':'in_progress','prep_status':'in_progress','writer_status':'queued'}
    plan=['stock_master','godpick_recommendation'];labels=dict.fromkeys(plan,'x')
    a=monitor.model(s,{},plan,labels);assert a['finished']==0 and '預抓' in a['title'] and not a['all_ok']
    s['prep_status']='completed';a=monitor.model(s,{},plan,labels);assert '等待' in a['title'] and a['finished']==0

def test_parallel_market_requests_actually_overlap(tmp_path):
    now=dt('2026-11-30T19:00:00');barrier=threading.Barrier(2,timeout=3)
    class ParallelHTTP(HTTP):
        def get(self,url,*args,**kw):
            if url in pref.ar.URLS.values():barrier.wait()
            return super().get(url,*args,**kw)
    calendar._ATTEMPTS.clear();v=calendar.refresh(tmp_path,http=ParallelHTTP([FRI,MON]),now=now,parallel_markets=True)
    assert v['refresh']=='VERIFIED' and v['requests']==3
    assert all((tmp_path/'data/h190/daily'/m/(MON+'.json.gz')).exists() for m in pref.ar.URLS)

def test_artifact_same_run_roundtrip_and_tamper(tmp_path,monkeypatch):
    project=tmp_path/'project';project.mkdir();subprocess.run(['git','init','-q',str(project)],check=True)
    subprocess.run(['git','-C',str(project),'-c','user.name=Test','-c','user.email=test@example.org','commit','--allow-empty','-qm','base'],check=True)
    now=dt('2026-11-30T19:00:00');calendar._ATTEMPTS.clear()
    def refresh(path,**kw):return calendar.refresh(path,http=HTTP([FRI,MON]),now=now,**kw)
    # Deliberately place nonpublic data alongside prefetch outputs.
    (project/'godpick_records.json').write_text('private fixture')
    a=tmp_path/'artifact';m=pref.make_artifact(project,a,ident=ID,refresh=refresh)
    assert len(m['files'])==4 and 'godpick_records.json' not in m['files'] and not (a/'godpick_records.json').exists()
    target=tmp_path/'target';target.mkdir();assert len(pref.merge_artifact(target,a,ident=ID,now=now))==4
    assert not pref.merge_artifact(target,a,ident=ID,now=now)
    with pytest.raises(ValueError,match='identity'):pref.merge_artifact(target,a,ident={**ID,'attempt':'2'},now=now)
    path=next(iter(m['files']));(a/path).write_bytes(b'tamper')
    with pytest.raises(ValueError,match='digest'):pref.merge_artifact(target,a,ident=ID,now=now)

def test_conflicting_prefetch_does_not_partially_modify_target(tmp_path,monkeypatch):
    now=dt('2026-11-30T19:00:00');ar=pref.ar;monkeypatch.setitem(ar.MIN_ROWS,'TWSE',1)
    a=tmp_path/'a';target=tmp_path/'target';target.mkdir()
    cal='data/h190/calendar/2026-11.json';rel='data/h190/daily/TWSE/'+MON+'.json.gz'
    payload={'version':ar.VERSION,'market':'TWSE','day':MON,'observed_at':now.isoformat(),'source_url':ar.URLS['TWSE'],'basis':'RAW_UNADJUSTED_FIRST_OBSERVED_BACKFILL','row_count':1,'rows':[['2330',100,101,99,100,100,10000,1]]}
    ar._write(target/rel,ar._seal(payload));before=(target/rel).read_bytes()
    ar._write(a/cal,ar._seal({'version':ar.VERSION,'month':'2026-11','observed_at':now.isoformat(),'source_url':ar.CAL_URL,'days':[FRI,MON]}))
    ar._write(a/rel,ar._seal({**payload,'rows':[['2330',101,102,100,101,100,10100,1]]}))
    (a/'manifest.json').write_text(json.dumps({'version':pref.VERSION,**ID,'files':{p:hashlib.sha256((a/p).read_bytes()).hexdigest() for p in (cal,rel)}}))
    with pytest.raises(ValueError,match='immutable'):pref.merge_artifact(target,a,ident=ID,now=now)
    assert not (target/cal).exists() and (target/rel).read_bytes()==before

def test_workflow_single_runner_preserves_existing_writer_group():
    import yaml
    root=Path(__file__).resolve().parents[1]
    manual=yaml.safe_load((root/'.github/workflows/godpick_manual_force_v191.yml').read_text())
    central=yaml.safe_load((root/'.github/workflows/godpick_auto_scheduler_v191.yml').read_text())
    assert 'concurrency' not in manual and set(manual['jobs'])=={'direct'}
    writer=manual['jobs']['direct'];assert 'needs' not in writer and writer['concurrency']==central['concurrency']
    steps=writer['steps'];runs=[s.get('run','') for s in steps]
    assert sum(s.get('uses','').startswith('actions/setup-python@') for s in steps)==1
    assert next(i for i,s in enumerate(runs) if 'h258r29_prepare.py' in s)<next(i for i,s in enumerate(runs) if 'python godpick_h258r13_direct.py' in s)
    assert not any('continue-on-error' in s for s in steps if s.get('id')=='restore')
