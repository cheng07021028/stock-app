"""R11 regression: Python 3.11 grammar, fail-fast receipts, TIB roster recovery."""
from pathlib import Path
from datetime import date
import builtins
import copy
import json
import sys
import pandas as pd
import pytest
from test_h260_r6 import master
from test_h260_r8 import isin_row
from test_h260_r4 import fixture as research_fixture, offline
from test_h138_unattended import setup, NOW, CFG, MockGitHub, ok_eod

ROOT=Path(__file__).resolve().parents[1]


def test_h105_python311_grammar():
    # Native 3.11 does the strict check in the workflow. On newer Python the
    # pre-PEP701 grammar reproduces the syntax defect hidden by Python 3.12+.
    source=(ROOT/'godpick_h105_future_blackhorse_engine.py').read_text('utf-8')
    if sys.version_info[:2] <= (3,11):
        compile(source,'godpick_h105_future_blackhorse_engine.py','exec')
    else:
        parso=pytest.importorskip('parso')
        grammar=parso.load_grammar(version='3.11')
        original='f"{black["類別"].value_counts(normalize=True).max():.0%}"'
        assert list(grammar.iter_errors(grammar.parse(original)))
        assert not list(grammar.iter_errors(grammar.parse(source)))


def test_manifest_syntax_gate_reads_but_does_not_import(tmp_path):
    from godpick_h258r23_deploy_guard import check_python_syntax
    files={'good.py':{},'bad.py':{}}
    (tmp_path/'h250_release_manifest.json').write_text(json.dumps({'files':files}))
    (tmp_path/'good.py').write_text('raise RuntimeError("must not import")')
    (tmp_path/'bad.py').write_text('if :\n    pass')
    assert check_python_syntax(tmp_path)==['bad.py:1']
    assert not (tmp_path/'__pycache__').exists()


def test_h105_fails_before_scan(monkeypatch):
    import godpick_auto_update_tasks as t
    import godpick_headless_page_loader as loader
    monkeypatch.setattr(t,'_ensure_records_authority_safe',lambda:([{'record_id':'x'}],[],False))
    monkeypatch.setattr(loader,'load_page_namespace',lambda *a,**k:pytest.fail('scan must not start'))
    old=builtins.__import__
    def importing(name,*a,**k):
        if name=='godpick_h105_future_blackhorse_engine':
            raise SyntaxError('private-text',('/private/godpick_h105_future_blackhorse_engine.py',1278,1,'private-source'))
        return old(name,*a,**k)
    monkeypatch.setattr(builtins,'__import__',importing)
    r=t.task_auto_recommendation({'h258r21_full_scope':True})
    assert not r['ok'] and r['details']['scan_invoked'] is False
    assert 'godpick_h105_future_blackhorse_engine.py:1278' in r['message']
    assert 'private' not in str(r) and r['details']['h138_auto_seal']['confirmed'] is False


def test_h138_syntax_metadata_does_not_seal(monkeypatch,offline):
    import godpick_h105_future_blackhorse_engine as h105
    from godpick_h94_research_selection_intelligence import decorate_decision_tables
    from godpick_h138_unattended_bridge import seal_scheduled_decision
    f,t=research_fixture();r,ns=setup()
    ns['__headless_st__'].session_state['candidate_diagnosis_store']=f
    ns['_h85_decode_h79_core_tables']=lambda x:t
    ns['decorate_h94_decision_tables']=decorate_decision_tables
    def fail(*a,**k):raise SyntaxError('private-text',('/private/godpick_h105_future_blackhorse_engine.py',1278,1,'private-source'))
    monkeypatch.setattr(h105,'decorate_decision_tables',fail)
    api=MockGitHub();x=seal_scheduled_decision(r,ns,now=NOW,config=CFG,transport=api,eod_checker=ok_eod)
    assert x['status']=='H138_H105_RESEARCH_FAILED' and x['h105_error_line']==1278 and api.writes==0
    assert x['h105_error_file']=='godpick_h105_future_blackhorse_engine.py' and 'private' not in str(x)


def test_direct_csv_has_safe_syntax_location(monkeypatch):
    import godpick_h249_queue as q
    import godpick_h258r13_direct as d
    import godpick_auto_scheduler as s
    from test_h249_queue import MemoryHTTP, NOW as QNOW, IDENTITY
    monkeypatch.setattr(q,'clock',lambda:QNOW)
    store=q.Store('test','owner','repo',http=MemoryHTTP());req,_=q.enqueue(store,d.MODE,QNOW,route=d.ROUTE)
    assert q.claim(store,req['id'],d.MODE,IDENTITY,QNOW,route=d.ROUTE)
    plan=s.DEFAULT_EXECUTION_ORDER
    def call(k):
        if k!=d.REC:return {'ok':True}
        return {'ok':False,'message':'H138_H105_PRE_SCAN_SYNTAX_ERROR','details':{'h138_auto_seal':{'status':'H138_H105_PRE_SCAN_SYNTAX_ERROR','h105_status':'FAILED','h105_error_type':'SyntaxError','h105_error_file':'godpick_h105_future_blackhorse_engine.py','h105_error_line':1278,'h105_python':'3.11','confirmed':False}}}
    doc,ok=d.execute(store,req['id'],IDENTITY,copy.deepcopy(s.DEFAULT_SETTINGS),plan,{k:lambda opts,k=k:call(k) for k in plan})
    assert not ok and 'H260R11 SYNTAX godpick_h105_future_blackhorse_engine.py:1278 PY 3.11' in doc['results'][-1]['message']
    assert doc['results'][-1]['status']=='FAILED'


@pytest.mark.parametrize('name',['巨鎧精密-創','錼創科技-KY創','成信實業*-創','測試－KY 創'])
def test_actual_tib_name_conventions(master,monkeypatch,name):
    monkeypatch.setattr(master,'_master_today',lambda:date(2026,12,18))
    monkeypatch.setattr(master,'_master_read',lambda _: '<table>'+isin_row('7812',name,'2026/09/22')+'</table>')
    f,diag=master._fetch_twse_isin_base()
    assert len(f)==1 and diag['innovation_rows']==1 and f.iloc[0]['market']=='上市'


def test_tib_suffix_does_not_authorize_unknown_market(master,monkeypatch):
    monkeypatch.setattr(master,'_master_read',lambda _: '<table>'+isin_row('7812','測試-創','2026/09/22').replace('<td>上市</td>','<td>預計上市</td>')+'</table>')
    f,diag=master._fetch_twse_isin_base();assert f.empty and diag['innovation_rows']==0


def tib_fixture():
    base=pd.DataFrame([{'code':str(i),'name':'上市'+str(i),'market':'上市'} for i in range(1000,2100)])
    tib=pd.DataFrame([{'code':str(i),'name':'創新'+str(i)+'-創','market':'上市'} for i in range(7700,7730)])
    prior=pd.concat([base,tib],ignore_index=True)
    return base,tib,prior,{'twse_info':{'innovation_rows':0}}


def test_tib_30_rows_restore_only_current_verified_roster(master,monkeypatch):
    base,tib,prior,info=tib_fixture()
    monkeypatch.setattr(master,'_master_current_company_roster',lambda *a:(pd.concat([base,tib]),'VERIFIED'))
    out,conf=master._reconcile_tib_membership(base,info,prior)
    assert not conf and out.code.is_unique and len(out)==1130 and info['tib_coverage']['restored']==30
    assert set(out[out.code.isin(tib.code)].source)=={'official_current_tib_roster'}
    from godpick_h250r6_monitor import master_transition_suffix,safe_tracking_message
    text=master_transition_suffix(master._master_transition_summary(info))
    assert 'H260R11 TIB VERIFIED official 30 restored 30 prior_missing 30 source VERIFIED' in text
    assert 'H260R11 TIB VERIFIED' in safe_tracking_message('stock_master','H259R7H2 MASTER VERIFIED｜rows 2380｜TWSE 1104｜TPEX 900｜ESB 376'+text)


@pytest.mark.parametrize('status',['HTTP_503','DATE_STALE','VERIFIED'])
def test_unverified_tib_not_restored_from_old_cache(master,monkeypatch,status):
    base,tib,prior,info=tib_fixture()
    monkeypatch.setattr(master,'_master_current_company_roster',lambda *a:(base,status))
    out,conf=master._reconcile_tib_membership(base,info,prior)
    assert not conf and out.equals(base) and info['tib_coverage']['status']=='PENDING'


@pytest.mark.parametrize('reason',['cross_market','future','name_mismatch'])
def test_tib_identity_conflicts_not_silently_overwritten(master,monkeypatch,reason):
    base,tib,prior,info=tib_fixture();code=tib.iloc[0].code
    if reason=='cross_market':base=pd.concat([base,pd.DataFrame([{'code':code,'name':'舊名','market':'興櫃'}])])
    elif reason=='future':info['twse_info']['future_listings']=[{'code':code}]
    else:base=pd.concat([base,pd.DataFrame([{'code':code,'name':'異名','market':'上市'}])])
    monkeypatch.setattr(master,'_master_current_company_roster',lambda *a:(tib,'VERIFIED'))
    out,conf=master._reconcile_tib_membership(base,info,prior)
    assert code in conf and out.equals(base) and info['tib_coverage']['status']=='CONFLICT'
