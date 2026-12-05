from datetime import timedelta
import copy,json
import pytest
import godpick_h250r10_recovery as rec
import godpick_h250r7_tracking as r
import godpick_h258r28_actions as act
import test_h258r30_reconcile as fixture
import test_h250r7_tracking as t


def test_new_event_eligibility_survives_diagnostic_persistence(tmp_path):
    a,row,i,ix,p=fixture.data(tmp_path)
    row[rec.ATTEMPT]=r.compact({'version':rec.VERSION,'identity':i,'at':(a.cal.now-timedelta(minutes=5)).isoformat(),'day':a.latest,'status':'OFFICIAL_RAW_MISMATCH','probe_revision':'R30'})
    # A budget-limited run may save the new review but never contact provider.
    cfg=dict(fixture.CFG,_h258r28_index=ix,_h258r32_persist=True)
    patches,s,_=rec.plan([row],a,r.TASKS[0],100,dict(cfg,adjusted_max_symbols=0),lambda *_:pytest.fail('budget zero'))
    assert s['ADJUSTED_EVENT_RETRY_ELIGIBLE']==1 and s['ADJUSTED_SYMBOLS_ATTEMPTED']==0
    changed=dict(row,**patches['A']);assert changed[rec.ATTEMPT]==row[rec.ATTEMPT]
    assert json.loads(changed[rec.GAP_FIELDS[0]])['corporate_action_review']['status']=='ACTION_EVENT_CORROBORATED'
    # Must remain eligible even though current diagnostic is already saved.
    p['bars'][t.DAYS[0]]=(96,95) # strict ratio still fails; no proof promotion
    patches,s,_=rec.plan([changed],a,r.TASKS[0],100,cfg,lambda *_:p)
    assert s['ADJUSTED_EVENT_RETRY_ATTEMPTED']==1 and s['ADJUSTED_PENDING']==1
    assert r.ADJ_PROOF not in patches['A']
    changed=dict(changed,**patches['A']);assert json.loads(changed[rec.ATTEMPT])['event_fingerprint']
    _,s,_=rec.plan([changed],a,r.TASKS[0],100,cfg,lambda *_:pytest.fail('same evidence must not bypass cooldown again'))
    assert s['ADJUSTED_SYMBOLS_ATTEMPTED']==0


def test_fingerprint_ignores_receipt_redownload_and_rejects_pending(tmp_path):
    a,row,i,ix,p=fixture.data(tmp_path);review=act.review(a,i,ix)
    f=rec.event_fingerprint(review);assert len(f)==64
    changed=copy.deepcopy(review);changed['events'][0]['receipts']=['b'*64]
    assert rec.event_fingerprint(changed)==f
    changed['events'][0]['reference']-=1;assert rec.event_fingerprint(changed)!=f
    changed['events'][0]['status']='ACTION_ANCHOR_PENDING';assert rec.event_fingerprint(changed)==''


def test_confirmed_new_event_still_requires_real_price_proof(tmp_path):
    a,row,i,ix,p=fixture.data(tmp_path)
    row[rec.ATTEMPT]=r.compact({'version':rec.VERSION,'identity':i,'at':(a.cal.now-timedelta(minutes=5)).isoformat(),'day':a.latest,'status':'OFFICIAL_RAW_MISMATCH','probe_revision':'R30'})
    patches,s,_=rec.plan([row],a,r.TASKS[0],100,dict(fixture.CFG,_h258r28_index=ix),lambda *_:p)
    assert s['ADJUSTED_EVENT_RETRY_ATTEMPTED']==1 and s['ADJUSTED_EVENT_SCALE_VERIFIED']==1
    assert r.adjusted_proof_valid(dict(row,**patches['A']),a,i)


def test_report_windows_prioritize_conflicts_without_starvation(tmp_path,monkeypatch):
    import godpick_h250r9_evidence as evidence
    import test_h258r28_actions as f
    a=f.archive();old=t.row('OLD',推薦日期='2026-10-30');row=t.row('NEW')
    i=r.identity(row,a.cal.now)
    row[rec.ATTEMPT]=r.compact({'version':rec.VERSION,'identity':i,'at':(a.cal.now-timedelta(minutes=5)).isoformat(),'day':a.latest,'status':'OFFICIAL_RAW_MISMATCH'})
    monkeypatch.setattr(evidence,'resolve',lambda row,a:(row,{},'READY'))
    monkeypatch.setattr(r,'adjusted_proof_valid',lambda *args,**kw:False)
    monkeypatch.setattr(act,'_WINDOW_ATTEMPTS',{})
    http=f.HTTP({'stat':'error'})
    _,s=act.collect([old,row],a,tmp_path,http=http,live=True,budget=1)
    assert http.calls[0][1]['params']['startDate']=='20261101'
    assert s['ACTION_CONFLICT_WINDOWS_QUERIED']==1
    act.collect([old,row],a,tmp_path,http=http,live=True,budget=1)
    assert http.calls[1][1]['params']['startDate']=='20261001'
