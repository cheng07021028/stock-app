"""H259-R7-H4: reproduce the observed stale compact anchor without live writes."""
import ast
from pathlib import Path
from unittest.mock import Mock
import pandas as pd
import pytest
from godpick_h97_audit_authority_guard import (bind_candidate, candidate_binding_matches,
    resolve_current_core, stamp_core, compact_anchor_core, validate_core_for_scan)
from godpick_h138_unattended_bridge import seal_scheduled_decision
from test_h138_unattended import setup, sample, NOW, CFG, MockGitHub, ok_eod

DAY=NOW.date().isoformat()
RUN='RUN_SAME'
SIG='actual-scanner-signature'

def marker(frame, run=RUN):
    return bind_candidate(frame,run_id=run,run_date=DAY,scan_signature=SIG)

def core(frame, run=RUN):
    return stamp_core({'created_at':DAY+' 21:44:10','source':'test','audit':frame.to_dict('records'),
        'actionable':[], 'research':[], 'health':[]},frame,run_id=run,run_date=DAY)

def resolve(old, frame, mk, builder):
    return resolve_current_core(old, frame, marker=mk, run_id=RUN,run_date=DAY,
                                scan_signature=SIG,builder=builder)

def test_observed_legacy_anchor_rebuild_then_seal():
    r,ns=setup(); frame=sample();st=ns['__headless_st__'].session_state
    old={'version':'v191_h97_compact_h79_snapshot_20260924','source':'h97-background-full-persist',
         'created_at':DAY+' 21:35:26','actionable':[{'股票代號':'9999'}],'research':[],'health':[]}
    b=Mock(return_value=core(frame));new,why=resolve(old,frame,marker(frame),b)
    assert why=='REBUILT_CURRENT_SCAN:UNBOUND_LEGACY_CORE';b.assert_called_once_with()
    assert new['actionable']==[] and old['actionable']==[{'股票代號':'9999'}]
    # JSON-compatible compact anchor must retain the original audit and metadata.
    import json
    st['h85_h79_core_tables']=json.loads(json.dumps(compact_anchor_core(new),ensure_ascii=False))
    ns['validate_h97_core_for_scan']=validate_core_for_scan
    ns['_h85_decode_h79_core_tables']=lambda raw:{'audit':pd.DataFrame(raw['audit'])}
    api=MockGitHub();receipt=seal_scheduled_decision(r,ns,now=NOW,config=CFG,transport=api,eod_checker=ok_eod)
    assert receipt['confirmed'] and receipt['trading_authority'] is False and api.writes==1

@pytest.mark.parametrize('bad',[{},None,{'run_id':'OLD'}])
def test_no_rebuild_without_scanner_provenance(bad):
    frame=sample();b=Mock(return_value=core(frame));new,why=resolve(core(frame,'OLD'),frame,bad,b)
    assert not new and why=='CANDIDATE_RUN_UNBOUND';b.assert_not_called()

def test_candidate_scope_changed_after_binding():
    frame=sample();mk=marker(frame);frame=frame.assign(股票代號='2317');b=Mock()
    assert resolve({},frame,mk,b)==({},'CANDIDATE_RUN_UNBOUND');b.assert_not_called()

def test_valid_same_run_reused_once_without_rebuild():
    frame=sample();c=core(frame);b=Mock();assert resolve(c,frame,marker(frame),b)==(c,'REUSE_CURRENT_SCAN_MATCH');b.assert_not_called()

@pytest.mark.parametrize('reason',['CORE_EMPTY','UNBOUND_LEGACY_CORE','RUN_ID_MISMATCH','AUDIT_EMPTY','CANDIDATE_SIGNATURE_MISMATCH'])
def test_invalid_rebuild_never_restamped(reason):
    f=sample();new=core(f)
    if reason=='CORE_EMPTY':new={}
    elif reason=='UNBOUND_LEGACY_CORE':new={'created_at':'old','audit':new['audit']}
    elif reason=='RUN_ID_MISMATCH':new=core(f,'OLD')
    elif reason=='AUDIT_EMPTY':new['audit']=[]
    else:new=core(f.assign(股票代號='2317'))
    b=Mock(return_value=new);assert resolve({},f,marker(f),b)==({},'CORE_BUILD_REJECTED:'+reason);b.assert_called_once_with()

def test_core_builder_failure_safe():
    f=sample();b=Mock(side_effect=ValueError('private detail'));assert resolve({},f,marker(f),b)==({},'CORE_BUILD_EXCEPTION:ValueError')

def test_anchor_does_not_invent_legacy_metadata():
    old={'created_at':'old','actionable':[],'health':[]};assert compact_anchor_core(old)==old

def test_actual_page_sync_calls_proven_resolver_before_persistence():
    p=Path(__file__).resolve().parents[1]/'pages/7_股神推薦.py';src=p.read_text();tree=ast.parse(src)
    funcs={n.name:ast.get_source_segment(src,n) for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in {'_save_latest_recommendation_pack','_build_recommend_df','_run_page07_automation_v191_h2'}}
    sync=funcs['_save_latest_recommendation_pack'];scan=funcs['_build_recommend_df'];runner=funcs['_run_page07_automation_v191_h2']
    assert sync.index('resolve_current_core(')<sync.index('merge_final_actionable_frame(action_df')<sync.index('compact_anchor_core(h85_h79_core_tables)')
    assert '_h86_existing_core.get("created_at")' not in sync
    assert scan.index('pop(_k("h259_candidate_run_binding")')<scan.index('bind_candidate(')
    assert runner.index('candidate_binding_matches(')<runner.index('_save_recommend_result_to_state(')<runner.index('validate_h97_core_for_scan(')<runner.index('_v159_auto_record_actionable_recommendations(')
