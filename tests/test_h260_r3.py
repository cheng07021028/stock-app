from datetime import date
import pandas as pd
import pytest
from godpick_h105_future_blackhorse_engine import _infer_market_day
from godpick_h134_decision_vault import build_snapshot
from godpick_h138_unattended_bridge import seal_scheduled_decision
from test_h138_unattended import setup, NOW, CFG, MockGitHub, ok_eod, sample
DAY=NOW.date().isoformat()
OLD='2026-10-19'

def test_page07_real_fields_and_later_rows():
    f=pd.DataFrame({'K線最後交易日':[OLD]*6+[DAY],'本輪市場最新交易日':[DAY]*7,'推薦日期':[OLD]*7})
    assert _infer_market_day(f)==DAY
    assert _infer_market_day(f.iloc[:6])==OLD

def test_no_invented_market_date():
    f=pd.DataFrame({'K線最後交易日':['UNKNOWN'],'本輪市場最新交易日':[DAY],'推薦日期':[DAY]})
    assert _infer_market_day(f)==''
    assert _infer_market_day(f.drop(columns='K線最後交易日'))==''
    assert _infer_market_day(pd.DataFrame({'推薦日期':[DAY]}))==''

@pytest.mark.parametrize('bad,expected',[(OLD,'EVIDENCE_OLDER_THAN_RESEARCH_DAY'),('', 'MISSING_OR_INVALID_EVIDENCE_DATE'),('UNKNOWN','MISSING_OR_INVALID_EVIDENCE_DATE'),('2026-10-21','EVIDENCE_FROM_FUTURE_RECHECK')])
def test_mixed_dates_not_accepted(bad,expected):
    f=pd.DataFrame([{'股票代號':'2330','H126權威層別':'B｜待驗證觀察','H126研究資訊截止日':DAY},{'股票代號':'2317','H126權威層別':'B｜待驗證觀察','H126研究資訊截止日':bad}])
    assert build_snapshot(f,research_day=NOW.date(),source='SCHEDULED_PAGE07_H126',captured_at=NOW)['payload']['freshness']==expected

def test_seal_diagnoses_unknown_and_old_without_remote_write():
    r,ns=setup(); f=sample(date(2026,10,19));f['K線最後交易日']=OLD
    ns['__headless_st__'].session_state['candidate_diagnosis_store']=f
    ns['_h85_decode_h79_core_tables']=lambda x:{'audit':f}
    api=MockGitHub(); x=seal_scheduled_decision(r,ns,now=NOW,config=CFG,transport=api,eod_checker=ok_eod)
    assert x['status']=='H126_EVIDENCE_NOT_CURRENT' and x['evidence_old']==1 and x['candidate_bar_latest']==OLD and x['expected_day']==DAY and x['scan_ok'] and api.writes==0

def test_page07_to_h110_to_h126_to_remote(monkeypatch):
    import godpick_h105_future_blackhorse_engine as m
    from godpick_h110_evidence_integrity import audit
    r,ns=setup(); f=sample(); f=f.drop(columns=['H110研究資訊截止日']); f['K線最後交易日']=DAY; f['本輪市場最新交易日']=DAY
    ns['__headless_st__'].session_state['candidate_diagnosis_store']=f
    ns['_h85_decode_h79_core_tables']=lambda x:{'audit':f.copy()}
    # Test the real H105 date inference and H110 audit on a Page07-shaped row;
    # unrelated ranking/official/network processing is deliberately not invoked.
    def decor(tables,**kw):
        day=m._infer_market_day(kw['candidate_df'],tables)
        assert day==DAY
        frame=tables['audit'].copy()
        cols=audit(frame.iloc[0].to_dict(),market_day=date.fromisoformat(day),info_asof=date.fromisoformat(day),asof_mode='LIVE_SAME_DAY')
        for k,v in cols.items():frame[k]=v
        return {'audit':frame}
    ns['decorate_h94_decision_tables']=decor
    api=MockGitHub(); x=seal_scheduled_decision(r,ns,now=NOW,config=CFG,transport=api,eod_checker=ok_eod)
    assert x['confirmed'] and api.writes==1

def test_direct_receipt_retains_date_details(monkeypatch):
    import copy
    import godpick_h249_queue as q
    import godpick_h258r13_direct as d
    import godpick_auto_scheduler as s
    from test_h249_queue import MemoryHTTP, NOW as QNOW, IDENTITY
    monkeypatch.setattr(q,'clock',lambda:QNOW)
    store=q.Store('test','owner','repo',http=MemoryHTTP())
    req,_=q.enqueue(store,d.MODE,QNOW,route=d.ROUTE)
    assert q.claim(store,req['id'],d.MODE,IDENTITY,QNOW,route=d.ROUTE)
    plan=s.DEFAULT_EXECUTION_ORDER
    def call(k):
        if k!=d.REC:return {'ok':True}
        return {'ok':True,'warning':True,'details':{'h138_auto_seal':{'status':'H126_EVIDENCE_NOT_CURRENT','freshness':'EVIDENCE_OLDER_THAN_RESEARCH_DAY','expected_day':DAY,'candidate_bar_latest':OLD,'evidence_rows':2,'evidence_old':2,'evidence_missing':0,'scan_ok':True,'confirmed':False,'empty_audit_status':'NOT_APPLICABLE'}}}
    doc,ok=d.execute(store,req['id'],IDENTITY,copy.deepcopy(s.DEFAULT_SETTINGS),plan,{k:lambda opts,k=k:call(k) for k in plan})
    msg=doc['results'][-1]['message']
    assert not ok and 'EVIDENCE_OLDER_THAN_RESEARCH_DAY' in msg and '舊日 2' in msg and '應核日 '+DAY in msg and 'K線最新日 '+OLD in msg
