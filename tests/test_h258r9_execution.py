import ast
import copy
from datetime import date
from pathlib import Path
import threading
import time
from unittest.mock import Mock
import pandas as pd
import pytest
import godpick_h258r9_execution as r
from godpick_h250r6_monitor import ProgressPublisher, model

ROOT=Path(__file__).resolve().parents[1]
PAGE=ROOT/'pages/0_大盤走勢.py'

def fn(name, ns):
    tree=ast.parse(PAGE.read_text('utf-8-sig'))
    node=[x for x in tree.body if isinstance(x,ast.FunctionDef) and x.name==name][-1]
    code=ast.Module(body=[node],type_ignores=[])
    ns.update({'date':date,'pd':pd,'Any':object})
    exec(compile(code,str(PAGE),'exec'),ns)
    return ns[name]

def test_interactive_serial(monkeypatch):
    monkeypatch.delenv('GITHUB_ACTIONS',raising=False)
    main=threading.get_ident()
    with r.observe_job('macro_full',lambda e:None):
        assert r.read_map(lambda x:threading.get_ident(),range(4))==[main]*4
        assert r.deadline() is None

def test_parallel_reads_bounded_and_ordered(monkeypatch):
    monkeypatch.setenv('GITHUB_ACTIONS','true')
    barrier=threading.Barrier(3)
    ids=set()
    def fetch(x):
        ids.add(threading.get_ident());barrier.wait(timeout=3);return x*2
    with r.observe_job('macro_full',lambda e:None):
        assert r.read_map(fetch,[2,1,3],workers=3)==[4,2,6]
    assert len(ids)==3 and not r.active()

def test_heartbeat_and_stage_observational(monkeypatch,capsys):
    monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.setattr(r,'HEARTBEAT_SECONDS',.01)
    events=[]
    with r.observe_job('macro_full',events.append):
        r.stage('三大法人');r.stage('private secret');time.sleep(.06)
    text=capsys.readouterr().out
    assert 'worker heartbeat' in text and '三大法人' in text and 'private secret' not in text
    assert events==[{'event':'job_stage','job':'macro_full','stage':'三大法人'}]
    assert not r.active() and not any(t.name=='h258r9-heartbeat' for t in threading.enumerate())

def test_exception_cleanup(monkeypatch):
    monkeypatch.setenv('GITHUB_ACTIONS','true')
    with pytest.raises(ValueError):
        with r.observe_job('macro_full',lambda e:None):raise ValueError('test')
    assert not r.active()

def test_close_cache_only_missing_and_single_write(monkeypatch):
    monkeypatch.setenv('GITHUB_ACTIONS','true');days=[date(2026,11,26),date(2026,11,27),date(2026,11,30)]
    cache={'20261126':{'close':100}}; seen=[];write=Mock()
    def fetch(d,timeout):seen.append(d);return {'ok':True,'close':120}
    f=fn('_batch_fetch_close_cache',{'_read_cache':lambda:cache,'_write_cache':write,'_recent_business_dates':lambda *a:days,'_fetch_twse_close':fetch})
    with r.observe_job('macro_full',lambda e:None):added,msg=f(days[-1])
    assert added==2 and set(seen)==set(days[1:]) and write.call_count==1
    assert cache['20261126']=={'close':100}

def test_budget_exhaustion_never_neutral_success(monkeypatch):
    monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.setattr(r,'deadline',lambda *a:0)
    http=Mock()
    f=fn('_fetch_twse_institutional_manual',{'requests':http,'timedelta':__import__('datetime').timedelta})
    with r.observe_job('macro_full',lambda e:None):res=f(date(2026,11,30))
    assert not res['ok'] and '時間預算' in res['error'] and not http.get.called

def test_stage_receipt_no_false_completion():
    class Store:
        def __init__(self):self.rows=[]
        def write(self,path,doc,sha):self.rows.append(copy.deepcopy(doc));return 'a'*40
    store=Store();p=ProgressPublisher(store,'123','1',{'macro_full':'00'})
    p({'event':'run_start','pending_jobs':['macro_full']});p({'event':'job_start','job':'macro_full'})
    p({'event':'job_stage','job':'macro_full','stage':'三大法人'});p({'event':'job_stage','job':'macro_full','stage':'secret'})
    m=model({'available':True,'run_id':'123','attempt':'1','status':'in_progress','progress':p.doc},{},['macro_full'],{'macro_full':'00'})
    assert m['rows']['macro_full']['stage']=='三大法人' and m['finished']==0 and not m['all_ok'] and len(store.rows)==3
    p({'event':'job_complete','job':'macro_full','status':'FAILED'})
    assert p.doc['rows']['macro_full']['status']=='FAILED'
