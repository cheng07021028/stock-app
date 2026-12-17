"""H260-R6 stock master roster and pre-write failure recovery."""
import csv, io, json, sys, datetime as dt
from types import SimpleNamespace
import pytest
import pandas as pd
import requests
import godpick_auto_update_tasks as tasks
from godpick_h250r6_monitor import safe_tracking_message, master_source_suffix
from godpick_h248_retry_policy import classify, immediate_retry_allowed, decision, TZ

@pytest.fixture(autouse=True)
def master(monkeypatch):
    if not hasattr(sys.modules.get('streamlit'),'cache_data'):
        monkeypatch.setitem(sys.modules,'streamlit',SimpleNamespace(cache_data=lambda **k:lambda f:f,secrets={}))
    import stock_master_service as m
    return m

def current():
    return dt.datetime.now(TZ).date()

def rows(n=900,start=4000,day=None):
    return [{'SecuritiesCompanyCode':str(start+i),'CompanyAbbreviation':'測試'+str(i),'SecuritiesIndustryCode':'24',**({'Date':day} if day else {})} for i in range(n)]

def csv_text(n=900,start=4000,day=None,change=None):
    fields=['出表日期','公司代號','公司名稱','公司簡稱','產業別']
    f=io.StringIO();w=csv.DictWriter(f,fieldnames=fields);w.writeheader()
    for i in range(n):
        r={'出表日期':day or current().strftime('%Y%m%d'),'公司代號':str(start+i),'公司名稱':'測試公司','公司簡稱':'測試'+str(i),'產業別':'24'}
        if change:change(r,i)
        w.writerow(r)
    return f.getvalue()

def test_primary_success_no_fallback(master,monkeypatch):
    calls=[]
    def read(url): calls.append(url);return json.dumps(rows())
    monkeypatch.setattr(master,'_master_read',read)
    f,d=master._fetch_tpex_base('上櫃');assert len(f)==900 and d['selected']=='OPENAPI' and len(calls)==1
    assert set(f.market)=={'上櫃'}

@pytest.mark.parametrize('primary',['<html>redirect</html>','[]',json.dumps([{'wrong':'x'}]),json.dumps(rows(10))])
def test_fallback_after_bad_primary(master,monkeypatch,primary):
    calls=[]
    def read(url): calls.append(url);return csv_text() if url.endswith('.csv') else primary
    monkeypatch.setattr(master,'_master_read',read)
    f,d=master._fetch_tpex_base('上櫃');assert len(f)==900 and d['selected']=='MOPS_CSV' and len(calls)==2
    assert d['report_day']==current().isoformat() and d['attempts']['OPENAPI']!='VERIFIED'
    assert set(f.source_api)=={'mops_csv'}

def test_esb_fallback_keeps_market(master,monkeypatch):
    monkeypatch.setattr(master,'_master_read',lambda u:csv_text(379,7000) if u.endswith('_R.csv') else '[]')
    f,d=master._fetch_tpex_base('興櫃');assert len(f)==379 and set(f.market)=={'興櫃'} and d['selected']=='MOPS_CSV'

@pytest.mark.parametrize('day,reason',[(lambda: (current()-dt.timedelta(days=4)).strftime('%Y%m%d'),'DATE_STALE'),(lambda:(current()+dt.timedelta(days=1)).strftime('%Y%m%d'),'DATE_FUTURE'),(lambda:'notdate','DATE_INVALID')])
def test_stale_or_invalid_csv(master,day,reason):
    with pytest.raises(ValueError,match=reason):master._parse_tpex_roster(csv_text(day=day()),'上櫃',csv_source=True)

@pytest.mark.parametrize('change,reason',[(lambda r,i:r.update({'公司代號':'4000'}) if i==1 else None,'DUPLICATE'),(lambda r,i:r.update({'公司簡稱':''}) if i==0 else None,'BAD_ROWS'),(lambda r,i:r.update({'出表日期':''}) if i==0 else None,'DATE_MISSING'),(lambda r,i:r.update({'出表日期':(current()-dt.timedelta(days=1)).strftime('%Y%m%d')}) if i==0 else None,'DATE_INVALID')])
def test_invalid_rows_block(master,change,reason):
    with pytest.raises(ValueError,match=reason):master._parse_tpex_roster(csv_text(change=change),'上櫃',csv_source=True)

def test_roc_date(master):
    d=current();f,day,_=master._parse_tpex_roster(csv_text(day=f'{d.year-1911}{d.month:02d}{d.day:02d}'),'上櫃',csv_source=True)
    assert len(f)==900 and day==d.isoformat()

def test_transient_read_retry_then_recover(master,monkeypatch):
    import time
    calls=[];monkeypatch.setattr(time,'sleep',lambda _:None)
    def read(u):
        calls.append(u)
        if len(calls)<=2:raise requests.exceptions.Timeout('secret')
        return json.dumps(rows())
    monkeypatch.setattr(master,'_master_read',read)
    f,d=master._fetch_tpex_base('上櫃');assert len(f)==900 and len(calls)==3 and d['selected']=='OPENAPI'

def test_two_failed_rounds_safe_no_stale_reuse(master,monkeypatch):
    import time
    calls=[];monkeypatch.setattr(time,'sleep',lambda _:None)
    def read(u):calls.append(u);raise requests.exceptions.ConnectionError('secret-token')
    monkeypatch.setattr(master,'_master_read',read)
    f,d=master._fetch_tpex_base('上櫃');assert f.empty and len(calls)==4 and 'secret' not in str(d)
    assert d['attempts']=={'OPENAPI':'CONNECTION','MOPS_CSV':'CONNECTION'}

def test_permission_does_not_retry_round(master,monkeypatch):
    calls=[]
    def read(u):calls.append(u);raise master._RosterRejected('HTTP_403')
    monkeypatch.setattr(master,'_master_read',read)
    f,d=master._fetch_tpex_base('上櫃');assert f.empty and len(calls)==2

@pytest.mark.parametrize('status,body,expected',[(302,b'html','HTTP_302'),(503,b'bad','HTTP_503'),(200,b'','EMPTY_OR_OVERSIZE')])
def test_http_status_no_redirect_no_tls_bypass(master,monkeypatch,status,body,expected):
    def get(u,**kw):
        assert kw['allow_redirects'] is False and kw.get('verify',True) is True
        return SimpleNamespace(status_code=status,content=body)
    monkeypatch.setattr(master.requests,'get',get)
    with pytest.raises(ValueError,match=expected):master._master_read('https://www.tpex.org.tw/test')

def setup_full(master,monkeypatch,*,bad=False,conflict=False,save=True):
    tw=pd.DataFrame([dict(code=str(1000+i),name='上市',market='上市') for i in range(1101)])
    esb=pd.DataFrame([dict(code=str(7000+i),name='興櫃',market='興櫃') for i in range(379)])
    monkeypatch.setattr(master,'_fetch_twse_isin_base',lambda:(tw,{'rows':len(tw)}))
    real=master._fetch_tpex_base
    def fetch(mode):
        if mode=='興櫃':return esb,{'rows':len(esb)}
        return real(mode)
    monkeypatch.setattr(master,'_fetch_tpex_base',fetch)
    def read(u):
        if not u.endswith('.csv'):raise master._RosterRejected('HTTP_503')
        return '[]' if bad else csv_text(start=1500 if conflict else 4000)
    monkeypatch.setattr(master,'_master_read',read)
    monkeypatch.setattr(master,'_load_stock_master_cache_from_repo',lambda:master.empty_master_df())
    monkeypatch.setattr(master,'_apply_yahoo_primary_categories',lambda f,**k:(f,{}))
    monkeypatch.setattr(master,'_apply_master_overrides',lambda f:f)
    writes=[]
    def persist(f,**k):writes.append((len(f),k));return save,'VERIFIED' if save else 'REMOTE_UNVERIFIED'
    monkeypatch.setattr(master,'_save_master_cache_to_repo',persist)
    return writes

def test_real_adapter_1101_900_379_fallback_success(master,monkeypatch):
    writes=setup_full(master,monkeypatch);r=tasks.task_stock_master()
    assert r['ok'] and writes==[(2380,{'sync_github':True,'require_remote':True})]
    assert 'TPEX MOPS_CSV' in safe_tracking_message('stock_master',r['message'])

@pytest.mark.parametrize('kw,code',[({'bad':True},'OFFICIAL_MARKET_MISSING'),({'conflict':True},'IDENTITY_CONFLICT'),({'save':False},'REMOTE_UNVERIFIED')])
def test_actual_adapter_keeps_gate(master,monkeypatch,kw,code):
    writes=setup_full(master,monkeypatch,**kw);r=tasks.task_stock_master();assert not r['ok'] and code in r['message']
    assert len(writes)==(1 if code=='REMOTE_UNVERIFIED' else 0) and not r['changed_files']

@pytest.mark.parametrize('a,b,expected',[('HTTP_503','TIMEOUT','TRANSIENT'),('HTTP_403','TIMEOUT','PERMISSION'),('SCHEMA','LOW_COUNT','UNKNOWN'),('HTTP_503','DATE_STALE','UNKNOWN')])
def test_retry_policy_only_known_read_failures(a,b,expected):
    msg='H259R7H2 MASTER OFFICIAL_MARKET_MISSING｜rows 0｜TWSE 1101｜TPEX 0｜ESB 379'+f'｜H260R6 TPEX NONE UNKNOWN {a} {b}'
    r={'ok':False,'message':msg};assert classify('stock_master',r)['code']==expected
    assert immediate_retry_allowed('stock_master',r)==(expected=='TRANSIENT')

def test_remote_unverified_never_retries():
    r={'ok':False,'message':'H259R7H2 MASTER REMOTE_UNVERIFIED｜rows 2380｜TWSE 1101｜TPEX 900｜ESB 379｜H260R6 TPEX MOPS_CSV 2026-12-17 HTTP_503 VERIFIED'}
    assert not immediate_retry_allowed('stock_master',r)

def test_monitor_rejects_untrusted_raw_error():
    assert master_source_suffix({'TPEX':{'selected':'NONE','report_day':'UNKNOWN','attempts':{'OPENAPI':'private-token','MOPS_CSV':'TIMEOUT'}}})==''


def test_large_market_drop_rejected_before_save(master,monkeypatch):
    writes=setup_full(master,monkeypatch)
    monkeypatch.setattr(master,'_master_read',lambda u:csv_text(800) if u.endswith('.csv') else '[]')
    prior=pd.DataFrame([dict(code=str(start+i),name='old',market=m) for start,n,m in ((1000,1101,'上市'),(4000,900,'上櫃'),(7000,379,'興櫃')) for i in range(n)])
    monkeypatch.setattr(master,'_load_stock_master_cache_from_repo',lambda:prior)
    r=tasks.task_stock_master();assert not r['ok'] and 'OFFICIAL_BASE_INCOMPLETE' in r['message'] and not writes


@pytest.mark.parametrize('code,verified,expected',[('VERIFIED',True,True),('VERIFIED',False,False),('LOCAL_OR_QUEUED',False,True),('REMOTE_UNVERIFIED',False,False),('SAVE_ERROR',False,False)])
def test_ui_local_receipt_not_just_row_count(master,code,verified,expected):
    f=pd.DataFrame([dict(code=str(1000+i),market=['上市','上櫃','興櫃'][i%3]) for i in range(1200)])
    master._master_result(f,code,verified=verified)
    assert master.master_refresh_accepted(f) is expected


@pytest.mark.parametrize('bad',[False,True])
def test_manual_batch_uses_actual_master_adapter(master,monkeypatch,bad):
    import copy
    import godpick_h249_queue as q
    import godpick_h258r13_direct as direct
    import godpick_auto_scheduler as s
    from test_h249_queue import MemoryHTTP,NOW,IDENTITY
    writes=setup_full(master,monkeypatch,bad=bad)
    monkeypatch.setattr(q,'clock',lambda:NOW)
    store=q.Store('test','owner','repo',http=MemoryHTTP())
    req,_=q.enqueue(store,direct.MODE,NOW,route=direct.ROUTE)
    assert q.claim(store,req['id'],direct.MODE,IDENTITY,NOW,route=direct.ROUTE)
    plan=s.DEFAULT_EXECUTION_ORDER;calls=[]
    handlers={k:lambda opts,k=k:(calls.append(k) or {'ok':True}) for k in plan}
    handlers['stock_master']=tasks.task_stock_master
    doc,ok=direct.execute(store,req['id'],IDENTITY,copy.deepcopy(s.DEFAULT_SETTINGS),plan,handlers)
    assert ok is not bad and doc['results'][0]['status']==('FAILED' if bad else 'SUCCESS')
    assert doc['results'][-1]['status']==('BLOCKED' if bad else 'SUCCESS')
    assert ('godpick_recommendation' in calls) is not bad
    assert len(writes)==(0 if bad else 1)
