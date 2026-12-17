import datetime as dt
import sys
from types import SimpleNamespace
import pytest
import pandas as pd
from test_h260_r6 import csv_text,current,master
import godpick_auto_update_tasks as tasks
from godpick_h250r6_monitor import safe_tracking_message,master_identity_suffix,superai_evidence_suffix


def simulate(master,monkeypatch,*,variant='ok'):
    # 1104 TWSE, 900 TPEX, 376 ESB with a stock concurrently reported
    # in ESB and TWSE. Dated secondary rosters resolve the overlapping code.
    groups=[('上市',1000,1104,'L'),('上櫃',4000,900,'O'),('興櫃',7000,376,'R')]
    frames={}
    for market,start,n,suffix in groups:
        frames[market]=pd.DataFrame([dict(code=str(start+i),name='測試'+str(i),market=market) for i in range(n)])
    frames['興櫃'].loc[0,['code','name']]=['1000','測試0']
    monkeypatch.setattr(master,'_fetch_twse_isin_base',lambda:(frames['上市'],{'rows':1104}))
    monkeypatch.setattr(master,'_fetch_tpex_base',lambda market:(frames[market],{'rows':len(frames[market])}))
    monkeypatch.setattr(master,'_load_stock_master_cache_from_repo',lambda:master.empty_master_df())
    monkeypatch.setattr(master,'_apply_yahoo_primary_categories',lambda f,**k:(f,{}))
    monkeypatch.setattr(master,'_apply_master_overrides',lambda f:f)
    def read(url):
        suffix=url.rsplit('_',1)[-1].split('.')[0]
        market,start,n,_=next(g for g in groups if g[-1]==suffix)
        if variant=='network' and suffix=='R':raise master._RosterRejected('HTTP_503')
        def change(row,i):
            if suffix=='R' and i==0:
                if variant=='ambiguous':row.update(公司代號='1000')
                else:row.update(公司代號='9999')
            if variant=='wrong_name' and suffix=='L' and i==0:row.update(公司簡稱='名稱衝突')
            if variant=='other_conflict' and suffix=='O' and i==0:row.update(公司代號='1001')
        return csv_text(n,start,day=(current()-dt.timedelta(days=1)).strftime('%Y%m%d') if variant=='old' and suffix=='L' else None,change=change)
    monkeypatch.setattr(master,'_master_read',read)
    writes=[]
    monkeypatch.setattr(master,'_save_master_cache_to_repo',lambda f,**k:(writes.append((f.copy(),k)) or (True,'VERIFIED')))
    return writes


def test_full_adapter_reconciles_only_verified_overlap(master,monkeypatch):
    writes=simulate(master,monkeypatch)
    result=tasks.task_stock_master()
    assert result['ok'],result
    assert len(writes)==1 and len(writes[0][0])==2379
    f=writes[0][0];assert f.code.is_unique and f.loc[f.code=='1000','market'].item()=='上市'
    assert '9999' not in set(f.code)  # no new code from the tie-break source
    assert writes[0][1]=={'sync_github':True,'require_remote':True}
    safe=safe_tracking_message('stock_master',result['message'])
    assert 'BASE VERIFIED count 1 resolved 1 codes 1000' in safe


@pytest.mark.parametrize('variant,status',[('old','EVIDENCE_PENDING'),('network','EVIDENCE_PENDING'),('ambiguous','PROOF_CONFLICT'),('wrong_name','UNRESOLVED'),('other_conflict','PROOF_CONFLICT')])
def test_unresolved_conflict_never_writes(master,monkeypatch,variant,status):
    writes=simulate(master,monkeypatch,variant=variant)
    result=tasks.task_stock_master()
    assert not result['ok'] and not writes and not result['changed_files']
    assert result['details']['master_receipt']['counts']=={'上市':1104,'上櫃':900,'興櫃':376}
    safe=safe_tracking_message('stock_master',result['message'])
    assert f'BASE {status} count 1 resolved 0 codes 1000' in safe


def test_in_place_market_change_rejected(master,monkeypatch):
    writes=simulate(master,monkeypatch)
    def corrupt(f,**kwargs):
        f.loc[f.code=='1000','market']='興櫃'
        return f,{}
    monkeypatch.setattr(master,'_apply_yahoo_primary_categories',corrupt)
    result=tasks.task_stock_master();assert not result['ok'] and not writes
    assert 'ENRICHMENT UNRESOLVED count 1 resolved 0 codes 1000' in result['message']


def test_twse_isin_strict_market_and_code(master,monkeypatch):
    def row(code,market):
        return '<tr>'+''.join(f'<td>{x}</td>' for x in [code,'TW0000000000','2026/12/17',market,'半導體業','ESVUFR',''])+'</tr>'
    raw='<table>'+row('2330 台積電','上市')+row('2331A 特別股','上市')+row('上市測試 2332','上市')+row('2333 名稱包含上市','興櫃')+'</table>'
    monkeypatch.setattr(master,'_master_read',lambda u:raw)
    f,d=master._fetch_twse_isin_base();assert list(f.code)==['2330'] and d['rows']==1


def test_superai_diagnostic_survives_safe_receipt():
    e={'verified':False,'stock_count':1000,'tpex_count':0,'margin_day':'2026-12-16','margin_expected_day':'2026-12-16','taifex_expected_day':'2026-12-17','pcr_day':'2026-12-17','reasons':['TPEx上櫃融資券覆蓋不足','外資臺指期資料日 未知']}
    msg=superai_evidence_suffix(e,{'persistence':'REMOTE_CONFIRMED'},['H258R4 TAIFEX HTTP_503 secret-value'])
    safe=safe_tracking_message('super_ai_context','raw secret'+msg)
    assert 'TPEX_COVERAGE,FUTURES_DATE' in safe and 'HTTP_503' in safe and 'secret' not in safe and 'persist REMOTE_CONFIRMED' in safe


def test_identity_whitelist_refuses_bad_codes():
    assert not master_identity_suffix({'stage':'BASE','status':'UNRESOLVED','count':1,'resolved':0,'codes':['secret']})


def test_twse_margin_retry_and_safe_codes(monkeypatch):
    import requests
    import godpick_super_ai_market_context as m
    calls=[]
    def get(*a,**k):
        calls.append(1)
        if len(calls)==1:raise requests.exceptions.Timeout('secret')
        return SimpleNamespace(raise_for_status=lambda:None,json=lambda:{'date':'20261217'})
    monkeypatch.setattr(m.requests,'get',get)
    monkeypatch.setattr(m,'_parse_twse_margin_payload',lambda p:({'2330':{}},{}))
    result,info,msg=m.fetch_twse_margin(date=dt.datetime(2026,12,17))
    assert len(calls)==2 and result and info['TWSE融資券資料日期']=='2026-12-17'
    calls.clear()
    def denied(*a,**k):
        calls.append(1);r=requests.Response();r.status_code=403
        raise requests.HTTPError('secret',response=r)
    monkeypatch.setattr(m.requests,'get',denied)
    result,info,msg=m.fetch_twse_margin(date=dt.datetime(2026,12,17))
    assert not result and len(calls)==1 and 'HTTP_403' in msg and 'secret' not in msg
