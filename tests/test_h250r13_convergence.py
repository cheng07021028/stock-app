# -*- coding: utf-8 -*-
import json
from datetime import timedelta
from unittest.mock import patch
import pandas as pd
import test_h250r7_tracking as t
import test_h250r8_tracking as v8
import test_h250r9_evidence as v9
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as x
import godpick_h250r9_evidence as e


def apply(rows,patches):
    return [dict(row,**patches.get(row['record_id'],{})) for row in rows]


def test_query_attempts_always_in_selected_commit_and_converge():
    a=t.archive();rows=[t.row(str(i)) for i in range(13)];calls=[]
    def provider(*args):calls.append(args);return v8.provider()
    for _ in range(30):
        p,s,g=x.plan(rows,a,r.TASKS[0],3,{},provider)
        assert len(p)<=3
        assert s['ADJUSTED_ATTEMPTS_PLANNED']==sum(x.ATTEMPT in d for d in p.values())
        rows=apply(rows,p)
        if not p:break
    assert all(r.adjusted_proof_valid(z,a,r.identity(z,a.cal.now)) for z in rows)
    assert all(r.RAW_PROOF in z for z in rows)
    assert not p


def test_capped_failures_do_not_requery_without_saved_cooldown():
    a=t.archive();rows=[t.row(str(i)) for i in range(9)];calls=[]
    def provider(*args):calls.append(args);raise ValueError('HTTP_429')
    for _ in range(30):
        p,s,g=x.plan(rows,a,r.TASKS[0],2,{},provider);rows=apply(rows,p)
        if not p:break
    assert all(x.ATTEMPT in z for z in rows)
    assert all(r.parse(z[x.ATTEMPT])['status']=='HTTP_429' for z in rows)
    assert all(r.ADJ_PROOF not in z for z in rows)
    n=len(calls)
    p,s,g=x.plan(rows,a,r.TASKS[0],2,{},provider)
    assert not p and len(calls)==n and s['ADJUSTED_COOLDOWN']==9


def test_limit_one_new_and_existing_raw_progress():
    a=t.archive();rows=[t.row(str(i)) for i in range(6)]
    for _ in range(20):
        p,s,g=x.plan(rows,a,r.TASKS[0],1,{},lambda *a:v8.provider());rows=apply(rows,p)
        if not p:break
    assert all(r.RAW_PROOF in z and r.ADJ_PROOF in z for z in rows)
    assert not p


def test_missing_base_has_precise_quote_queue():
    a=t.archive(missing=t.DAYS[0]);row=t.row(推薦價格=None)
    p,s,g=x.plan([row],a,r.TASKS[0],10,{'adjusted_max_symbols':0})
    z=dict(row,**p['A']);doc=r.parse(z[x.GAP_FIELDS[0]])
    assert doc['state']=='BASE_PENDING'
    assert ('TWSE',t.DAYS[0],'2330','MARKET_PARTITION_MISSING') in x.queue_from_rows([z])
    assert r.RAW_PROOF not in z


def test_closed_anchor_gap_has_both_market_targets():
    a=v9.market_archive(missing=t.DAYS[4]);row=t.row(推薦日期='2026-11-07',推薦價格=104)
    p,s,g=x.plan([row],a,r.TASKS[1],10,{})
    z=dict(row,**p['A']);q=x.queue_from_rows([z]);assert len(q)==2
    assert {k[0] for k in q}=={'TWSE','TPEX'} and all(k[1]==t.DAYS[4] for k in q)
    assert z['推薦日期']=='2026-11-07' and r.NPROOF not in z


def test_period_audit_excludes_old_proof_when_archive_gap_appears():
    a=t.archive();row=t.row();p,s,g=x.plan([row],a,r.TASKS[1],10,{})
    z=dict(row,**p['A']);assert e.saved_nday(z,5,t.NOW)==5
    a=t.archive(missing=t.DAYS[5]);p,s,g=x.plan([z],a,r.TASKS[1],10,{});zz=dict(z,**p['A'])
    assert zz[r.N_COLS[2]]==5 and e.saved_nday(zz,5,t.NOW) is None
    assert e.saved_nday(zz,1,t.NOW)==1
    doc=r.parse(zz[x.GAP_FIELDS[1]]);assert doc['periods']['5']=='QUOTE_PENDING'
    summary=x.period_summary(pd.DataFrame([zz]),t.NOW)
    assert summary.iloc[2]['行情／日曆／證據待證']==1
    assert summary.iloc[0]['R13已核實']==1
    assert summary.iloc[-1]['尚未到期']==1


def test_period_repair_reactivates_verified_sample():
    a=t.archive(missing=t.DAYS[5]);row=t.row();p,s,g=x.plan([row],a,r.TASKS[1],10,{});z=dict(row,**p['A'])
    assert e.saved_nday(z,5,t.NOW) is None
    p,s,g=x.plan([z],t.archive(),r.TASKS[1],10,{});z.update(p['A'])
    assert e.saved_nday(z,5,t.NOW)==5
    assert not x.plan([z],t.archive(),r.TASKS[1],10,{})[0]


def test_bad_old_proof_target_detected_and_recomputed():
    a=t.archive();row=t.row();p,s,g=x.plan([row],a,r.TASKS[1],10,{});z=dict(row,**p['A'])
    proof=json.loads(z[r.NPROOF]);proof['periods']['1']['target']=t.DAYS[2];z[r.NPROOF]=json.dumps(proof)
    assert x.period_audit(z,a,r.identity(z,a.cal.now))['1']=='PROOF_PENDING'
    p,s,g=x.plan([z],a,r.TASKS[1],10,{});z.update(p['A'])
    assert r.parse(z[r.NPROOF])['periods']['1']['target']==t.DAYS[1]
    assert e.saved_nday(z,1,t.NOW)==1


def test_duplicate_ids_excluded_from_stats_and_quote_queue():
    a=t.archive();row=t.row();p,s,g=x.plan([row],a,r.TASKS[1],10,{});z=dict(row,**p['A'])
    df=pd.DataFrame([z,z]);assert e.verified_frame(df,t.NOW).notna().sum().sum()==0
    assert x.diagnostics_table(df).iloc[1]['原始身分待證']==2
    assert len(x.diagnostic_details(df))==6
    assert x.period_summary(df,t.NOW).iloc[0]['身分待證']==2
    assert not x.plan([z,z],a,r.TASKS[1],10,{})[0]
    assert not x.queue_from_rows([z,z])


def test_period_summary_denominator_including_unknown_and_missing_identity():
    a=t.archive();row=t.row();p,s,g=x.plan([row],a,r.TASKS[1],10,{});z=dict(row,**p['A'])
    df=pd.DataFrame([z,t.row('B',推薦日期=''),t.row('C')]);out=x.period_summary(df,t.NOW)
    for _,q in out.iterrows():
        assert q['歷史總筆數']==q['R13已核實']+q['尚未到期']+q['身分待證']+q['行情／日曆／證據待證']+q['未完成R13鑑識']
    assert out.iloc[0]['未完成R13鑑識']==1


def test_no_remote_confirmation_no_attempt_confirmation():
    import sys
    obj=t.Authority();obj.setUp();obj.report.github_ok=False
    with patch.dict(sys.modules,{'godpick_h241_github_records':obj.h,'godpick_persistence_service':obj.p,'godpick_auto_update_tasks':obj.tasks}),patch.object(r,'load_archive',return_value=t.archive()),patch.object(r,'fetch_adjusted',return_value=v8.provider()):
        out=r.task(r.TASKS[0],{'archive_max_rows':1},r10=True)
    assert not out['ok'];assert out['details']['diagnostics']['ADJUSTED_ATTEMPTS_PLANNED']==1
    assert out['details']['diagnostics']['ADJUSTED_ATTEMPTS_CONFIRMED']==0


def test_monitor_reports_confirmed_attempts_without_provider_payload():
    from godpick_h250r6_monitor import safe_tracking_message
    msg=safe_tracking_message(r.TASKS[0],'R10 推薦後績效｜08權威 30 筆／永久確認 2 筆／ADJUSTED_ATTEMPTS_CONFIRMED 3、ADJUSTED_ATTEMPTS_PLANNED 9 https://secret')
    assert '還原查詢履歷已保存 3' in msg and 'secret' not in msg and '9' not in msg
