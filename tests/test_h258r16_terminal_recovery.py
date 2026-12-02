import copy
import pytest
from types import SimpleNamespace
import godpick_h249_queue as q
import godpick_h258r13_direct as d
import godpick_h250r6_monitor as m
import godpick_auto_scheduler as s
from test_h249_queue import MemoryHTTP, Response, NOW, IDENTITY

class TerminalHTTP(MemoryHTTP):
    def __init__(self):
        super().__init__(); self.run=None;self.fail_next=False;self.stale_reads=0;self.stale_after_put=0;self.latest_attempt=1
    def get(self,url,**kw):
        if '/actions/runs/' in url:
            if not self.run:return Response(404)
            data=dict(self.run)
            if '/attempts/' not in url:data['run_attempt']=self.latest_attempt
            return Response(200,data)
        if '/contents/' in url and self.stale_reads:
            self.stale_reads-=1;return Response(404)
        return super().get(url,**kw)
    def put(self,url,**kw):
        response=super().put(url,**kw)
        if response.status_code in (200,201):
            if self.stale_after_put:
                self.stale_reads=self.stale_after_put;self.stale_after_put=0
            if self.fail_next:
                self.fail_next=False;raise TimeoutError()
        return response

@pytest.fixture
def partial(monkeypatch):
    monkeypatch.setattr(q,'clock',lambda:NOW);monkeypatch.setattr(q.time,'sleep',lambda x:None)
    http=TerminalHTTP();store=q.Store('test','owner','repo',http=http)
    row,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE);rid=row['id'];q.claim(store,rid,d.MODE,IDENTITY,NOW,route=d.ROUTE)
    plan=s.DEFAULT_EXECUTION_ORDER;q.note_force_plan(store,rid,IDENTITY,plan)
    for i,k in enumerate(plan[:9]):
        q.note_job(store,rid,IDENTITY,k,'STARTED');q.note_job(store,rid,IDENTITY,k,'RETURNED',result={'ok':True,'warning':i>=7})
    q.note_job(store,rid,IDENTITY,plan[9],'STARTED')
    http.run={'id':123,'run_attempt':1,'path':m.DIRECT_WORKFLOW,'event':'workflow_dispatch','display_title':'Direct | force_enabled_jobs | '+rid,'head_branch':'main','status':'completed','conclusion':'failure','updated_at':'2026-11-27T12:00:00Z'}
    return store,http,rid,plan

def test_terminal_screen_preserves_9_returns_and_stops_running(partial):
    store,http,rid,plan=partial
    snap={'available':True,'run_id':'123','attempt':'1','status':'completed','conclusion':'failure'}
    model=m.model(snap,{},plan,s.JOB_LABELS,queue_row=q.request_view(store,rid),queue_owner=IDENTITY)
    assert model['finished']==9 and model['counts']['SUCCESS']==7 and model['counts']['WARNING']==2
    assert model['rows'][plan[9]]['status']=='INTERRUPTED' and '已終止' in model['title']
    assert not model['all_ok'] and all(k not in model['rows'] for k in plan[10:])
    assert m.model({**snap,'status':'in_progress'}, {},plan,s.JOB_LABELS,queue_row=q.request_view(store,rid),queue_owner=IDENTITY)['rows'][plan[9]]['status']=='RUNNING'

def test_close_exact_terminal_only_after_explicit_review(partial):
    store,http,rid,plan=partial;before=copy.deepcopy(q.request_view(store,rid))
    assert not d.close_interrupted(store,rid,IDENTITY)
    assert d.close_interrupted(store,rid,IDENTITY,acknowledged=True)
    row=q.request_view(store,rid)
    assert row['state']=='INCOMPLETE' and row['execution_ok'] is False and row['jobs']==before['jobs']
    assert row['interrupted_review']['uncertain_jobs']==[plan[9]]
    assert row['interrupted_review']['not_started_jobs']==plan[10:]
    assert not q.claim(store,rid,d.MODE,'124.1',NOW,route=d.ROUTE)
    new,created=q.enqueue(store,d.MODE,NOW,route=d.ROUTE)
    assert created and new['id']!=rid

@pytest.mark.parametrize('bad',['active','404','wrong_request','wrong_workflow','later_attempt','wrong_owner'])
def test_do_not_release_unknown_or_other_run(partial,bad):
    store,http,rid,plan=partial;identity=IDENTITY
    if bad=='active':http.run['status']='in_progress'
    if bad=='404':http.run=None
    if bad=='wrong_request':http.run['display_title']='Direct | force_enabled_jobs | unrelated'
    if bad=='wrong_workflow':http.run['path']=m.WORKFLOW
    if bad=='later_attempt':http.latest_attempt=2
    if bad=='wrong_owner':identity='124.1'
    assert not d.close_interrupted(store,rid,identity,acknowledged=True)
    assert q.request_view(store,rid)['state']=='CLAIMED'

def test_accepted_put_with_transient_404_keeps_single_event(partial):
    store,http,rid,plan=partial;http.stale_after_put=2;before=http.puts
    assert d.durable_job_event(store,rid,IDENTITY,plan[9],'RETURNED',result={'ok':True})
    assert http.puts==before+1 and q.request_view(store,rid)['jobs'][plan[9]]['status']=='SUCCESS'

def test_ambiguous_transport_after_commit_reuses_same_nonce(partial):
    store,http,rid,plan=partial;http.fail_next=True;before=http.puts
    assert d.durable_job_event(store,rid,IDENTITY,plan[9],'RETURNED',result={'ok':True})
    assert http.puts==before+1 and q.request_view(store,rid)['jobs'][plan[9]]['state']=='RETURNED'
    with pytest.raises(q.GuardError):d.durable_job_event(store,rid,IDENTITY,plan[9],'RETURNED',result={'ok':True})

def test_start_retry_does_not_authorize_duplicate_handler(partial):
    store,http,rid,plan=partial;http.fail_next=True;before=http.puts
    assert d.durable_job_event(store,rid,IDENTITY,plan[10],'STARTED')
    assert http.puts==before+1
    with pytest.raises(q.GuardError):d.durable_job_event(store,rid,IDENTITY,plan[10],'STARTED')

def test_no_secret_in_guard_code():
    assert d.guard_code(q.GuardError('H249 write HTTP 403 https://secret'))=='CONTENTS_HTTP_403'
    assert d.guard_code(q.GuardError('private arbitrary secret'))=='GUARD_ERROR'

def test_full_execution_recovers_start_and_return_without_repeating_handlers(partial,monkeypatch):
    store,http,_,_=partial
    # New independent request on a fresh queue; do not resume a started request.
    store=q.Store('test','owner','repo',http=TerminalHTTP());http=store.http
    row,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE);rid=row['id'];q.claim(store,rid,d.MODE,IDENTITY,NOW,route=d.ROUTE)
    plan=s.DEFAULT_EXECUTION_ORDER;calls=[]
    def handler(k):
        calls.append(k)
        if k=='recommend_list_n_day':http.fail_next=True  # RETURNED commit then lost response
        if k=='recommend_list_hits':http.stale_after_put=2
        return {'ok':True}
    def emit(event):
        if event.get('event')=='job_start' and event.get('job')=='recommend_list_hits':http.fail_next=True
    doc,ok=d.execute(store,rid,IDENTITY,copy.deepcopy(s.DEFAULT_SETTINGS),plan,{k:lambda opts,k=k:handler(k) for k in plan},emit=emit)
    assert ok and calls==plan and len(doc['results'])==14
    assert q.request_view(store,rid)['state']=='VERIFIED'


def test_monitor_stops_timer_and_offers_review(partial):
    from test_h258r14_manual_progress import render
    from test_h258r1_monitor import UI,PLAN,RID,row
    st=UI({'ok':True,'request_id':RID});r={**row(),'route':'direct_r13','plan_owner':'123.1','planned_jobs':PLAN,'jobs':{'stock_master':{'state':'RETURNED','status':'SUCCESS'},'godpick_recommendation':{'state':'STARTED','at':'2026-11-27T11:00:00+08:00'}}}
    snap={'available':True,'run_id':'123','attempt':'1','status':'completed','conclusion':'failure','workflow':m.DIRECT_WORKFLOW,'request_id':RID}
    render(st,r,ss=snap)
    assert '停止執行計時' in str(st.messages) and '已執行 ' not in str(st.messages)
    assert st.buttons['h258r16_close_'+RID]['disabled']
    assert st.buttons['h250r5_force_enabled']['disabled']
    st=UI({'ok':True,'request_id':RID});render(st,{**r,'state':'INCOMPLETE'},ss=snap)
    assert not st.buttons['h250r5_force_enabled']['disabled']


def test_telemetry_recovers_at_next_event():
    class Api:
        def __init__(self):self.doc=None;self.fail=False;self.cursor_calls=0
        def write(self,path,value,sha):
            if self.fail:self.fail=False;raise RuntimeError('temporary 409')
            self.doc=copy.deepcopy(value);return 'a'*40
        def progress_cursor(self,path,expected):self.cursor_calls+=1;return 'a'*40
    api=Api();p=m.ProgressPublisher(api,'123','1',{'stock_master':'09'})
    p({'event':'run_start','pending_jobs':['stock_master']});api.fail=True
    p({'event':'job_start','job':'stock_master'})
    assert p.enabled and p.recovering
    p({'event':'job_complete','job':'stock_master','status':'SUCCESS'})
    assert p.enabled and not p.recovering and api.cursor_calls==1
    assert api.doc['rows']['stock_master']['status']=='SUCCESS'


def test_cursor_never_overwrites_other_or_newer_progress():
    import base64,hashlib,json
    expected={'batch_id':'123.1','version':'H250-R6','mode':m.MODE,'plan':['stock_master'],'rows':{},'phase':'EXECUTING','seq':2}
    api=m.API('token','owner','repo')
    def set_remote(remote):
        raw=json.dumps(remote).encode();sha=hashlib.sha1(b'blob '+str(len(raw)).encode()+b'\0'+raw).hexdigest()
        api.get=lambda *a,**kw:({'sha':sha,'encoding':'base64','content':base64.b64encode(raw).decode()},'')
        return sha
    sha=set_remote({**expected,'seq':1});assert api.progress_cursor('p',expected)==sha
    for remote in ({**expected,'batch_id':'456.1'},{**expected,'seq':3},{**expected,'seq':1,'rows':{'stock_master':{'status':'SUCCESS'}}}):
        set_remote(remote)
        with pytest.raises(ValueError):api.progress_cursor('p',expected)
