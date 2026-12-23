"""R22 actual 12/22 -> 12/23 historical zero-price regression.
These are deterministic fixtures, not live official price observations.
"""
import json, copy, sys
from datetime import datetime
from unittest.mock import patch
import pytest
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as rec
from godpick_h250r2_nday import Calendar
from godpick_h259r12_research_audit import current_audit,market_review
from godpick_h260_r19_evidence import raw_evidence_resolved
from godpick_h259r14_closed_loop import audit_dependencies,apply_audit
from godpick_h250r6_monitor import safe_tracking_message
from godpick_h250r9_evidence import saved_nday
from test_h260_r19 import receipt
from test_h260_r20 import snapshot,response
from test_h250r7_tracking import Authority
import godpick_h206_market_gap as h206
import godpick_h213_quality_gate as quality
from types import SimpleNamespace
DAYS=['2026-12-17','2026-12-18','2026-12-21','2026-12-22','2026-12-23']
NOW=datetime.fromisoformat('2026-12-23T22:06:00+08:00')
GAP=DAYS[3]

def arc(mode='normal'):
    days=DAYS[:-1] if mode=='current_day' else DAYS
    cal=Calendar({'2026-12':set(days)},{'2026-12':NOW},NOW)
    missing={GAP}|({DAYS[2]} if mode=='other_missing' else set())
    bars=[(d,80,85,79,84) for d in days if d not in missing]
    if mode=='restored':bars.append((GAP,80,85,79,84))
    if mode=='duplicate':bars.extend([(GAP,80,85,79,84)]*2)
    index={('TWSE','8467'):bars,('TWSE','2330'):[(d,100,105,99,102) for d in days]}
    if mode=='cross_market':index[('TPEX','8467')]=[(GAP,80,85,79,84)]
    a=r.Archive(cal,index,{m:{d:True for d in days} for m in ('TWSE','TPEX')})
    if mode=='partition_missing':a.markets['TPEX'].pop(GAP)
    return a

def row(mode='normal',idx=1):
    v=receipt()
    if mode=='wrong_code':v['code']='2330'
    if mode=='positive':v['daily_activity']['reported_shares']=1000
    if mode=='missing_hash':v.pop('daily_report_sha256')
    if mode=='future':v['daily_observed_at']='2026-12-24T19:00:00+08:00'
    d={'version':rec.VERSION,'audit_revision':'R13','state':'QUOTE_PENDING','source_review':[v,v] if mode=='duplicate_receipt' else [v]}
    return {'record_id':'A','股票代號':'8467','市場別':'上市','推薦日期':DAYS[0],'推薦價格':79.8,'預估進場點':'80','突破確認價':'85','停損價':'78','第一壓力價':'90',rec.GAP_FIELDS[idx]:json.dumps(d)}

@pytest.mark.parametrize('idx',[1,2])
def test_reviewed_only_no_fabricated_metrics(idx):
    a=arc();x=row(idx=idx);before=copy.deepcopy(x)
    p,s,g=rec.plan([x],a,r.TASKS[idx],5000,{})
    assert x==before and s['QUOTE_PENDING']==0 and s['R22_REVIEWED_NO_PRICE']==1
    delta=p['A'];doc=json.loads(delta[rec.GAP_FIELDS[idx]])
    assert doc['state']=='QUOTE_PENDING' and doc['review_outcome']=='HISTORICAL_ZERO_NO_PRICE_REVIEWED' and doc['reviewed_no_price_days']==[GAP]
    assert r.N_COLS[1] not in delta and r.HIT_PROOF not in delta
    if idx==1:
        assert r.N_COLS[0] in delta and saved_nday(dict(x,**delta),3,NOW) is None
    else:assert set(delta)=={rec.GAP_FIELDS[idx]}
    merged=dict(x,**delta);p2,s2,_=rec.plan([merged],a,r.TASKS[idx],5000,{})
    assert not p2 and s2['R22_REVIEWED_NO_PRICE']==1

@pytest.mark.parametrize('idx',[1,2])
@pytest.mark.parametrize('mode',['wrong_code','positive','missing_hash','future','duplicate_receipt','other_missing','partition_missing','duplicate','cross_market','current_day'])
def test_unresolved_real_gaps_stay_warning(idx,mode):
    a=arc(mode);x=row(mode,idx);p,s,g=rec.plan([x],a,r.TASKS[idx],5000,{})
    assert s.get('R22_REVIEWED_NO_PRICE',0)==0 and s['QUOTE_PENDING']==1

@pytest.mark.parametrize('idx',[1,2])
def test_actual_new_price_reopens_normal_calculation(idx):
    x=row(idx=idx);p,s,g=rec.plan([x],arc(),r.TASKS[idx],5000,{})
    x=dict(x,**p['A']);p,s,g=rec.plan([x],arc('restored'),r.TASKS[idx],5000,{})
    assert s.get('R22_REVIEWED_NO_PRICE',0)==0 and s['READY']==1
    assert (r.N_COLS[1] if idx==1 else r.HIT_PROOF) in p['A']
    assert json.loads(p['A'][rec.GAP_FIELDS[idx]])['state']=='READY'

@pytest.mark.parametrize('idx',[1,2])
def test_95_record_batch_and_commit_failure(idx):
    a=arc();x=row(idx=idx);rows=[x]+[dict(x,record_id=f'other{i}',股票代號='2330',推薦價格=100) for i in range(94)]
    # Disjoint identity; no use of 8467 proof for any other symbol.
    o=Authority();o.setUp();o.rows=rows
    for durable in (True,False):
        o.report.github_ok=durable
        with patch.dict(sys.modules,{'godpick_h241_github_records':o.h,'godpick_persistence_service':o.p,'godpick_auto_update_tasks':o.tasks}),patch.object(r,'load_archive',return_value=a):out=r.task(r.TASKS[idx],{},r10=True)
        assert out['ok'] is durable
        assert out['details']['diagnostics']['R22_REVIEWED_NO_PRICE']==1
        if durable:
            assert not out['warning'] and out['details']['outcome']=='REVIEWED_NO_PRICE' and out['details']['evidence_outcome']=='REVIEWED_NO_PRICE'
            assert '已核實歷史無價格（不可計算） 1' in safe_tracking_message(r.TASKS[idx],out['message'])
        else:assert out['details']['outcome']=='REMOTE_PENDING'

@pytest.mark.parametrize('mode',['normal','other_missing','partition_missing','current_day','positive'])
def test_learning_fresh_audit_only_exact_historical_zero(tmp_path,mode):
    a=arc(mode);x=row(mode);p,s,g=rec.plan([x],a,r.TASKS[1],5000,{})
    x=dict(x,**p['A']);out=current_audit([x],tmp_path,now=NOW,archive=a)
    assert out['due_missing_periods']>=1
    assert raw_evidence_resolved(out,a.latest) is (mode=='normal')
    if mode=='normal':
        assert out['due_reviewed_no_price_periods']==1 and out['unresolved_due_periods']==0
        assert out['rows'][0]['T+3']=='QUOTE_PENDING' and saved_nday(x,3,NOW) is None

@pytest.mark.parametrize('bad',[{'due_reviewed_no_price_periods':0},{'due_zero_activity_periods':0},{'due_other_pending_periods':1},{'unknown_periods':1},{'status':'ARCHIVE_PENDING'},{'calendar':{'latest':'2026-12-22'}}])
def test_inconsistent_audit_stays_pending(bad):
    a={'status':'AUDITED','calendar':{'latest':DAYS[-1]},'due_missing_periods':1,'due_reviewed_no_price_periods':1,'due_zero_activity_periods':1,'due_other_pending_periods':0,'unknown_periods':0};a.update(bad)
    assert not raw_evidence_resolved(a,DAYS[-1])

@pytest.mark.parametrize('ready',[True,False])
def test_dependency_still_requires_h206(monkeypatch,tmp_path,ready):
    import godpick_h259r14_closed_loop as deps, godpick_h259r12_research_audit as audit
    a=arc();x=row();p,s,g=rec.plan([x],a,r.TASKS[1],5000,{});x=dict(x,**p['A']);current=current_audit([x],tmp_path,now=NOW,archive=a)
    monkeypatch.setattr(deps,'archive_status',lambda *a:{'paired_ready':True,'latest':DAYS[-1]})
    monkeypatch.setattr(audit,'current_audit',lambda *a,**k:current)
    monkeypatch.setattr(audit,'market_review',lambda *a,**k:{'status':'SEALED_RESEARCH_ONLY' if ready else 'STALE_OR_PENDING','snapshot_day':DAYS[-1],'expected_day':DAYS[-1]})
    result=audit_dependencies([x],tmp_path,now=NOW)
    assert result['raw_ready'] and result['status']==('READY' if ready else 'PENDING')
    assert result['issues']==([] if ready else ['H206_PENDING'])
    msg=apply_audit({'ok':True,'warning':False,'message':'｜H259-R7 可信回饋 0 筆／經驗樣本 0 筆／GitHub保存 VERIFIED'},result)
    assert bool(msg.get('warning')) is not ready and 'reviewed_no_price 1 unresolved 0' in safe_tracking_message('feedback_learning',msg['message'])

@pytest.mark.parametrize('mode,reason',[('old','REMOTE_DAY_MISMATCH'),('bad_blob','REMOTE_BLOB_MISMATCH'),('bad_seal','REMOTE_INTERNAL_SEAL'),('false_ready','REMOTE_COVERAGE'),('transport','REMOTE_TRANSPORT')])
def test_exact_remote_diagnostic(monkeypatch,mode,reason):
    for k,v in {'GITHUB_ACTIONS':'true','GITHUB_REPO_OWNER':'owner','GITHUB_REPO_NAME':'repo','GITHUB_TOKEN':'fake'}.items():monkeypatch.setenv(k,v)
    b=snapshot(day=DAYS[-1]);b['asof']=DAYS[-1]+'T20:58:00+08:00'
    if mode=='old':b=snapshot()
    if mode=='false_ready':b['status']='MARKET_READY'
    def get(*a,**kw):
        if mode=='transport':raise TimeoutError()
        return response(b,bad_blob=mode=='bad_blob',bad_seal=mode=='bad_seal')
    d={};local=snapshot();out,src=h206.latest_worker_snapshot(local,DAYS[-1],NOW,d,http=SimpleNamespace(get=get))
    assert out==local and src=='REMOTE_UNVERIFIED' and d['reason']==reason


def test_stale_publication_is_repaired_before_source_loop():
    b=snapshot(day=DAYS[-1]);old=snapshot()
    route=quality.h206_recovery_route(b,old,DAYS[-1]);assert route['route']=='H206' and not route['ready']
    assert quality.h206_recovery_route(b,b,DAYS[-1])['route']=='H190'
    b['coverage']['TPEX'].update(雙日有價=839,**{'雙日覆蓋率%':95.02});b['status']='MARKET_READY'
    assert quality.h206_recovery_route(b,b,DAYS[-1])['ready']


def test_h190_failure_trigger_cannot_bypass_verified_archive():
    import yaml
    from pathlib import Path
    w=yaml.safe_load(Path('.github/workflows/h206_market_gap.yml').read_text());a=w['jobs']['audit'];assert "conclusion == 'failure'" in a['if']
    assert 'head_repository.full_name == github.repository' in a['if']
    steps=a['steps'];pre=next(x for x in steps if x.get('name')=='R15 verify H190 published session archive');assert "github.event_name == 'workflow_run'" in pre['if'] and 'godpick_h259r14_closed_loop.py' in pre['run']
