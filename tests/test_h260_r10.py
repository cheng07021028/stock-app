"""H260-R10 exact reproduction of 3708 future-dated share exchange + TIB board."""
import datetime as dt
import json
import pandas as pd
import pytest
from test_h260_r6 import master
from test_h260_r8 import isin_row
import godpick_auto_update_tasks as tasks
from godpick_h250r6_monitor import safe_tracking_message

DAY=dt.date(2026,12,18)

def fixture(master, monkeypatch, *, old=True, quote=True, stale=False, day=DAY, other=False, remote=True, override=False, company=False, new_ipo=False):
    monkeypatch.setattr(master,'_master_today',lambda:day)
    code='3708'; oldname='上緯投控'; newname='上緯控股'
    if new_ipo: code='7999'; old=False
    tw='<table>'+''.join(isin_row(str(i),'上市'+str(i),'2020/01/01') for i in range(1000,2100))+isin_row(code,newname,'2026/12/21')+'</table>'
    o=[dict(SecuritiesCompanyCode=str(i),CompanyAbbreviation='上櫃'+str(i),SecuritiesIndustryCode='24') for i in range(4000,4900)]
    r=[dict(SecuritiesCompanyCode=str(i),CompanyAbbreviation='興櫃'+str(i),SecuritiesIndustryCode='24') for i in range(7000,7376)]
    if other:r.append(dict(SecuritiesCompanyCode=code,CompanyAbbreviation='異名',SecuritiesIndustryCode='24'))
    def q(c,n):return dict(Code=c,Name=n,Date=(day-dt.timedelta(days=int(stale))).strftime('%Y%m%d'),OpeningPrice='100',HighestPrice='105',LowestPrice='99',ClosingPrice='102',TradeVolume='1000',TradeValue='102000')
    quotes=[q(str(i),'上市'+str(i)) for i in range(1000,2100)]
    if not new_ipo:quotes.append(q(code,oldname))
    def read(u):
        if 'isin' in u:return tw
        if u.endswith('_O'):return json.dumps(o)
        if u.endswith('_R'):return json.dumps(r)
        if 'STOCK_DAY_ALL' in u:
            if quote:return json.dumps(quotes)
            raise master._RosterRejected('HTTP_503')
        if 't187ap03_L' in u and company and not u.endswith('.csv'):
            rows=[dict(SecuritiesCompanyCode=str(i),CompanyAbbreviation='上市'+str(i),SecuritiesIndustryCode='24',Date=day.strftime('%Y%m%d'),DateOfListing='20200101') for i in range(1000,2100)]
            if not new_ipo:rows.append(dict(SecuritiesCompanyCode=code,CompanyAbbreviation=oldname,SecuritiesIndustryCode='24',Date=day.strftime('%Y%m%d'),DateOfListing='20160831'))
            return json.dumps(rows)
        raise master._RosterRejected('HTTP_503')
    monkeypatch.setattr(master,'_master_read',read)
    monkeypatch.setattr(master,'_load_stock_master_cache_from_repo',lambda:pd.DataFrame([dict(code=code,name=oldname,market='上市')]) if old else master.empty_master_df())
    monkeypatch.setattr(master,'_overlay_repo_seed',lambda f,s:(f,0))
    monkeypatch.setattr(master,'_apply_yahoo_primary_categories',lambda f,**kw:(f,{}))
    def overrides(f):
        if override: f.loc[f.code.eq(code),'name']='舊手動名稱'
        return f
    monkeypatch.setattr(master,'_apply_master_overrides',overrides)
    writes=[]
    monkeypatch.setattr(master,'_save_master_cache_to_repo',lambda f,**kw:(writes.append(f.copy()) or (remote,'VERIFIED' if remote else 'REMOTE_UNVERIFIED')))
    return writes

@pytest.mark.parametrize('old',[True,False])
def test_3708_active_even_if_missing_prior(master,monkeypatch,old):
    w=fixture(master,monkeypatch,old=old,override=True)
    result=tasks.task_stock_master();assert result['ok'],result
    assert len(w)==1 and w[0].code.is_unique
    assert w[0].loc[w[0].code.eq('3708'),['market','name']].values.tolist()==[['上市','上緯投控']]
    assert 'H260R10 LIFE restored 3708' in safe_tracking_message('stock_master',result['message'])

@pytest.mark.parametrize('kwargs',[{'quote':False},{'stale':True},{'other':True}])
def test_missing_or_conflicting_current_proof_blocks(master,monkeypatch,kwargs):
    w=fixture(master,monkeypatch,**kwargs);r=tasks.task_stock_master()
    assert not r['ok'] and not w and 'IDENTITY_CONFLICT' in r['message']

def test_current_roster_original_listing_date_fallback(master,monkeypatch):
    w=fixture(master,monkeypatch,quote=False,company=True);r=tasks.task_stock_master()
    assert r['ok'],r
    assert w[0].loc[w[0].code.eq('3708'),'name'].tolist()==['上緯投控']

def test_future_ipo_without_prior_excluded_only_with_verified_roster(master,monkeypatch):
    w=fixture(master,monkeypatch,new_ipo=True,company=True);r=tasks.task_stock_master()
    assert r['ok'] and '7999' not in set(w[0].code) and 'excluded 7999' in r['message']

def test_effective_day_new_name_preserved(master,monkeypatch):
    w=fixture(master,monkeypatch,day=dt.date(2026,12,21),override=True);r=tasks.task_stock_master()
    assert r['ok'],r
    assert w[0].loc[w[0].code.eq('3708'),'name'].tolist()==['上緯控股']

def test_remote_fail_stays_failed(master,monkeypatch):
    w=fixture(master,monkeypatch,remote=False);r=tasks.task_stock_master()
    assert not r['ok'] and 'REMOTE_UNVERIFIED' in r['message'] and len(w)==1

@pytest.mark.parametrize('label',['上市-創新板','上市（創新板）','創新板','上市創新板','上市一般板'])
def test_tib_is_a_listed_board(master,monkeypatch,label):
    table='<table>'+isin_row('7812','稜研科技-創','2026/09/22').replace('<td>上市</td>',f'<td>{label}</td>')+'</table>'
    monkeypatch.setattr(master,'_master_today',lambda:DAY)
    monkeypatch.setattr(master,'_master_read',lambda u:table)
    f,_=master._fetch_twse_isin_base();assert f.loc[0,'market']=='上市' and f.loc[0,'code']=='7812'

def test_unknown_board_not_accepted(master,monkeypatch):
    table='<table>'+isin_row('7812','不明','2026/09/22').replace('<td>上市</td>','<td>預計上市</td>')+'</table>'
    monkeypatch.setattr(master,'_master_read',lambda u:table)
    f,_=master._fetch_twse_isin_base();assert f.empty

def test_individual_dated_trade_proof(master,monkeypatch):
    raw={'stat':'OK','title':'115年12月 3708 上緯投控 各日成交資訊','fields':['日期','成交股數','成交金額','開盤價','最高價','最低價','收盤價'],'data':[['115/12/18','1000','102000','100','105','99','102']]}
    monkeypatch.setattr(master,'_master_read',lambda u:json.dumps(raw))
    assert master._master_twse_named_stock_day('3708',DAY)=='上緯投控'
    assert master._master_twse_named_stock_day('3708',DAY-dt.timedelta(days=1))==''
    assert master._master_twse_named_stock_day('3709',DAY)==''
    raw['data']*=2;assert master._master_twse_named_stock_day('3708',DAY)==''

def test_two_effective_rows_same_market_not_duplicate(master,monkeypatch):
    monkeypatch.setattr(master,'_master_today',lambda:DAY)
    table='<table>'+isin_row('3708','上緯投控','2016/08/31')+isin_row('3708','上緯控股','2026/12/21')+'</table>'
    monkeypatch.setattr(master,'_master_read',lambda u:table)
    f,info=master._fetch_twse_isin_base()
    assert f.loc[0,'name']=='上緯投控' and info['active_future_overlap']==['3708']
    base,pending=master._resolve_future_master_rows(f,{'twse_info':info},master.empty_master_df())
    assert not pending and len(base)==1 and base.loc[0,'name']=='上緯投控'

def test_innovation_count_receipt(master,monkeypatch):
    monkeypatch.setattr(master,'_master_today',lambda:DAY)
    table='<table>'+''.join(isin_row(str(i),'創新-創','2026/09/22').replace('<td>上市</td>','<td>上市-創新板</td>') for i in range(7700,7730))+'</table>'
    monkeypatch.setattr(master,'_master_read',lambda u:table)
    f,info=master._fetch_twse_isin_base();assert len(f)==30 and info['innovation_rows']==30
    from godpick_h250r6_monitor import master_transition_suffix
    text=master_transition_suffix(master._master_transition_summary({'twse_info':info}))
    assert 'H260R10 TIB listed 30' in text
    assert 'H260R10 TIB listed 30' in safe_tracking_message('stock_master','H259R7H2 MASTER VERIFIED｜rows 2380｜TWSE 1104｜TPEX 900｜ESB 376'+text)
