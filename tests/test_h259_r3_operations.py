from datetime import datetime, timezone
from types import SimpleNamespace
import pytest
from godpick_h168_worker_live import read_shared_workers, should_autodispatch
from godpick_h258r26_quote_truth import prefer_official, quote_rejection
from godpick_h258r9_execution import valid_stage

class Response:
    def __init__(self, status, runs):self.status_code=status;self.runs=runs
    def json(self):return {'workflow_runs':self.runs}

def read(central,manual):
    def get(url,**kw):return manual if 'manual_force' in url else central
    return read_shared_workers(token='test',owner='owner',repo='repo',http_get=get,now=datetime(2026,12,8,tzinfo=timezone.utc))

def test_manual_only_occupies_shared_group():
    a=read(Response(200,[]),Response(200,[{'id':123,'status':'in_progress','created_at':'2026-12-08T00:00:00Z'}]))
    assert a['manual_occupied'] and not a['central_occupied'] and a['available']
    assert a['runs'][0]['channel']=='人工' and not should_autodispatch(True,a)

def test_partial_visibility_not_idle():
    a=read(Response(200,[]),Response(403,[]))
    assert not a['available'] and not a['occupied']
    a=read(Response(403,[]),Response(200,[{'id':123,'status':'queued'}]))
    assert a['available'] and a['occupied'] and not should_autodispatch(True,a)

def test_future_time_fallback_preserves_real_date():
    future=(100,'上市','trade','2026-12-08','13:30:00')
    prior=(99,'上市','TWSE_OFFICIAL_DAILY_CLOSE_H190','2026-12-07','13:30:00')
    assert prefer_official(future,prior,'2026-12-08',now_time='09:30:00')==(prior,True)
    assert quote_rejection(future[0],future[3],future[4],'','','2026-12-07','2026-12-08',now_time='09:30:00')=='FUTURE_QUOTE'
    assert quote_rejection(prior[0],prior[3],prior[4],'','','2026-12-07','2026-12-08',now_time='09:30:00')=='WAIT_NEW_TRADE'
    assert prefer_official(prior,future,'2026-12-08',now_time='09:30:00')==(prior,False)

def test_stock_stage_whitelist():
    assert valid_stage('stock_master','主檔Yahoo待補分類')
    assert not valid_stage('macro_full','主檔Yahoo待補分類')
    assert not valid_stage('stock_master','arbitrary token')

@pytest.mark.parametrize('future,save,expected',[(0,True,True),(1,True,False),(0,False,False)])
def test_expected_wait_only_does_not_mask_real_failure(monkeypatch,future,save,expected):
    import sys,pandas as pd
    import godpick_auto_update_tasks as t
    import godpick_headless_page_loader as loader
    monkeypatch.setitem(sys.modules,'godpick_persistence_service',SimpleNamespace(records_authority_signature=lambda:'test'))
    data=pd.DataFrame([{'股票代號':'2330'}]);updated=data.copy()
    updated.attrs['latest_refresh_summary']={'target':1,'success':0,'fail':1,'waiting_new_trade':1-future,'future_quote':future,'preserved_old_price':1}
    fake={'_refresh_latest_prices':lambda *a,**k:updated,'_save_records_dual':lambda *a,**k:save,'save_records_sync_fast':lambda:None,'__headless_st__':SimpleNamespace(session_state={})}
    monkeypatch.setattr(loader,'load_page_namespace',lambda *a,**k:fake);monkeypatch.setattr(t,'_load_page8_records',lambda:(data,[]))
    r=t.task_record_latest_price({});assert r['ok']==expected and r['warning']==expected

def test_master_skip_aux_and_no_old_market(monkeypatch):
    import pandas as pd
    import sys
    if not hasattr(sys.modules.get("streamlit"), "cache_data"):
        monkeypatch.setitem(sys.modules,"streamlit",SimpleNamespace(cache_data=lambda **kw:lambda f:f))
    import stock_master_service as m
    base=m._normalize_master_df(pd.DataFrame([{'code':'2330','name':'新名稱','market':'上市','official_industry':'半導體業','category':'半導體','source':'twse_isin_base'}]))
    old=m._normalize_master_df(pd.DataFrame([{'code':'2330','name':'舊名稱','market':'上櫃','official_industry':'舊產業','category':'半導體','source':'secondary_refine','待修原因':''}]))
    monkeypatch.setattr(m,'_build_utils_name_aux',lambda:pytest.fail('duplicate lookup'))
    assert m._apply_aux_name_market(base).equals(base)
    res,n=m._overlay_repo_seed(base,old);assert n==0 and res.iloc[0]['market']=='上市' and res.iloc[0]['name']=='新名稱'

def test_missing_market_does_not_start_yahoo_or_save(monkeypatch):
    import sys,pandas as pd
    if not hasattr(sys.modules.get("streamlit"), "cache_data"):monkeypatch.setitem(sys.modules,'streamlit',SimpleNamespace(cache_data=lambda **kw:lambda f:f))
    import stock_master_service as m
    base=m._normalize_master_df(pd.DataFrame([{'code':'2330','name':'台積電','market':'上市'}]))
    monkeypatch.setattr(m,'_build_formal_base_master',lambda:(base,{'rows':1,'twse_info':{'rows':1},'tpex_o_info':{'rows':0},'tpex_r_info':{'rows':0}}))
    monkeypatch.setattr(m,'_apply_yahoo_primary_categories',lambda *a,**kw:pytest.fail('must not fill incomplete base'))
    monkeypatch.setattr(m,'_save_master_cache_to_repo',lambda *a,**kw:pytest.fail('must not save incomplete base'))
    frame,logs=m.refresh_stock_master();assert frame.empty and '底座缺漏' in ' '.join(logs)
