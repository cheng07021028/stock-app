"""R17: real 12/21–12/22 H206 deficit and independent receipt regression."""
from copy import deepcopy
from datetime import datetime, timedelta
from pathlib import Path
import pytest
import godpick_h213_quality_gate as quality
from godpick_h250r6_monitor import safe_tracking_message,model
from godpick_h258r13_direct import validate_returned_result,validate_result
from godpick_h259r14_closed_loop import apply_audit
from godpick_h258r21_full_scope import full_plan

DAY='2026-12-21'
NOW=datetime.fromisoformat('2026-12-21T22:00:00+08:00')

def snapshot(tpex=837,day=DAY,status='PARTIAL_OR_STALE'):
    return {'day':day,'status':status,'trade_authority_changed':False,'errors':[],
            'coverage':{'TWSE':{'主檔一般股':1083,'雙日有價':1073},'TPEX':{'主檔一般股':883,'雙日有價':tpex}}}

def test_actual_deficit_not_old_one_pair():
    b=snapshot();result=quality.h206_recovery_route(b,b,DAY)
    assert result=={'ready':False,'route':'H190','reason':'PAIR_COVERAGE_PENDING','deficits':{'TWSE':0,'TPEX':2}}
    checks={'archive_ok':True,'calendar':True,'both_quotes':True,'H194':True,'H209':True,'H195':True,'H206_recovery':result['route']}
    assert quality.recovery_plan(NOW,DAY,checks)==['H190']

@pytest.mark.parametrize('paired,expected',[(837,2),(838,1),(839,0),(883,0)])
def test_exact_threshold(paired,expected):
    assert quality.h206_pair_status(snapshot(paired),DAY)['TPEX']==expected

def test_ready_archive_old_publication():
    b=snapshot(839,status='MARKET_READY');r=quality.h206_recovery_route(b,snapshot(838,day='2026-12-18'),DAY)
    assert r['route']=='H206' and r['ready'] is False
    assert quality.WORKFLOWS['H206']=='h206_market_gap.yml'
    assert quality.h206_recovery_route(b,b,DAY)['ready'] is True

@pytest.mark.parametrize('bad',[lambda b:b.update(errors=['bad']),lambda b:b.update(trade_authority_changed=True),lambda b:b['coverage'].pop('TWSE'),lambda b:b['coverage']['TPEX'].update(雙日有價=884),lambda b:b.update(day='2026-12-18')])
def test_invalid_current_pair_no_unsafe_dispatch(bad):
    b=snapshot();bad(b)
    assert quality.h206_recovery_route(b,{},DAY)['route']==''

def test_no_dispatch_outside_window():
    c={'archive_ok':True,'calendar':True,'both_quotes':True,'H206_recovery':'H206'}
    assert quality.recovery_plan(NOW.replace(hour=10),DAY,c)==[]
    assert quality.recovery_plan(NOW,DAY,{**c,'archive_ok':False})==[]

def receipt():
    plan=full_plan();ident='50826382865.1';rid='20261221-'+'1'*32
    results=[];journal={};terminal=[]
    for k in plan:
        st='WARNING' if k=='feedback_learning' else 'SUCCESS'
        x={'job':k,'run_key':f'{k}|FORCE|2026-12-21T22:59:50+08:00|{ident}','status':st,'message':'verified task'}
        j={'state':'RETURNED','status':st,'invoked':True,'at':'2026-12-21T23:08:55+08:00'}
        if k=='godpick_recommendation':x['formal_seal_status']=j['formal_seal_status']='CONFIRMED'
        results.append(x);journal[k]=j;terminal.append({a:x[a] for a in ('job','run_key','status')})
    doc={'version':'H258-R13','request_id':rid,'batch_id':ident,'planned_jobs':plan,'results':results,'all_success':False,'finished_at':'2026-12-21T23:09:00+08:00'}
    row={'mode':'force_enabled_jobs','route':'direct_r13','state':'INCOMPLETE','id':rid,'owner':ident,'plan_owner':ident,'planned_jobs':plan,'full_scope':True,'jobs':journal,'result':terminal}
    return doc,row

def test_partial_batch_exact_receipt_keeps_confirmed_07_without_batch_success():
    doc,row=receipt();assert validate_returned_result(doc,row) and not validate_result(doc,row)
    row.update(_direct_returned_verified=True,_direct_result=doc)
    labels={k:k for k in doc['planned_jobs']}
    m=model({'available':True,'run_id':'50826382865','attempt':'1','status':'completed','conclusion':'failure'}, {},doc['planned_jobs'],labels,queue_row=row,queue_owner=doc['batch_id'])
    assert m['counts']['SUCCESS']==13 and m['counts']['WARNING']==1 and m['formal_seal_status']=='CONFIRMED' and not m['all_ok']

@pytest.mark.parametrize('bad',[lambda d,r:d.update(batch_id='9.1'),lambda d,r:d['results'][0].update(run_key='wrong'),lambda d,r:r['result'][0].update(status='WARNING'),lambda d,r:r['jobs']['godpick_recommendation'].update(formal_seal_status='UNCONFIRMED'),lambda d,r:d.update(all_success=True),lambda d,r:r['jobs'].pop('feedback_learning'),lambda d,r:r['jobs']['record_latest_price'].update(invoked=False)])
def test_partial_receipt_rejects_wrong_identity_or_status(bad):
    doc,row=receipt();bad(doc,row);assert not validate_returned_result(doc,row)

def test_compact_h206_receipt_survives_filtering():
    a={'status':'PENDING','issues':['H206_PENDING'],'current_audit':{'due_missing_periods':0},'market_ready':False,'market_review':{'snapshot_day':DAY,'expected_day':DAY,'coverage':snapshot()['coverage']}}
    r=apply_audit({'ok':True,'warning':True,'message':'｜H259-R7 可信回饋 0 筆／經驗樣本 0 筆／GitHub保存 VERIFIED'},a)
    msg=safe_tracking_message('feedback_learning',r['message'])
    assert 'H260R17 H206 snapshot 2026-12-21 expected 2026-12-21 TWSE 1073/1083 need 0 TPEX 837/883 need 2' in msg
    assert r['warning'] and 'H206 PENDING' in msg

def test_manual_h206_publication_uses_independent_guard():
    import yaml
    w=yaml.safe_load((Path(__file__).resolve().parents[1]/'.github/workflows/h206_market_gap.yml').read_text())
    steps=w['jobs']['audit']['steps']
    for name in ('R15 verify H190 published session archive','R14 verify same-session H206 before publication','R15 verify published same-session H206'):
        assert "github.event_name == 'workflow_dispatch'" in next(s for s in steps if s.get('name')==name)['if']
