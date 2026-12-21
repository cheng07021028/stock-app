"""R14 screenshot-sized regression, using mocked official providers and storage."""
import datetime as dt
import json
import pandas as pd
import pytest
from test_h260_r6 import master
from test_h260_r8 import isin_row
from test_h260_r10 import fixture
from godpick_h250r6_monitor import safe_tracking_message
import godpick_auto_update_tasks as tasks
MON=dt.date(2026,12,21)

def case(master,monkeypatch,*,report=dt.date(2026,12,20),omit=(),rename=None,future=None,csv_report=None,conflict=False,remote=True):
    writes=fixture(master,monkeypatch,day=MON,remote=remote)
    base=[dict(code=str(i),name='上市'+str(i),market='上市') for i in range(1000,2071)]
    base.append(dict(code='3708',name='上緯控股',market='上市'))
    tib=[dict(code=str(i),name='創新'+str(i)+'-創',market='上市') for i in range(7700,7731)]
    tpex=[dict(code=str(i),name='上櫃'+str(i),market='上櫃') for i in range(4000,4903)]
    esb=[dict(code=str(i),name='興櫃'+str(i),market='興櫃') for i in range(7000,7376)]
    prior=pd.DataFrame(base+tib+tpex+esb)
    prior.loc[prior.code.eq('3708'),'name']='上緯投控'
    assert len(prior)==2382
    monkeypatch.setattr(master,'_load_stock_master_cache_from_repo',lambda:prior.copy())
    def rows(d,omit=(),rename=None,future=None):
        return [dict(SecuritiesCompanyCode=r.code,CompanyAbbreviation=(rename or {}).get(r.code,r.name),SecuritiesIndustryCode='24',Date=d.strftime('%Y%m%d'),DateOfListing=(future or {}).get(r.code,'20200101')) for r in prior[prior.market.eq('上市')].itertuples() if r.code not in omit]
    def provider(url):
        if 'isin' in url:return '<table>'+''.join(isin_row(r['code'],r['name'],'2020/01/01' if r['code']!='3708' else '2026/12/21') for r in base)+'</table>'
        if url.endswith('_O'):return json.dumps([dict(SecuritiesCompanyCode=r['code'],CompanyAbbreviation=r['name'],SecuritiesIndustryCode='24') for r in tpex])
        if url.endswith('_R'):return json.dumps([dict(SecuritiesCompanyCode=r['code'],CompanyAbbreviation=r['name'],SecuritiesIndustryCode='24') for r in esb])
        if 't187ap03_L' in url:
            if not url.endswith('.csv'):return json.dumps(rows(report,omit,rename,future))
            if csv_report is None:raise master._RosterRejected('HTTP_525')
            return pd.DataFrame(rows(csv_report,rename={'7700':'異名-創'} if conflict else None)).rename(columns={'SecuritiesCompanyCode':'公司代號','CompanyAbbreviation':'公司簡稱','SecuritiesIndustryCode':'產業別','Date':'出表日期','DateOfListing':'上市日期'}).to_csv(index=False)
        raise master._RosterRejected('HTTP_503')
    monkeypatch.setattr(master,'_master_read',provider)
    return writes

@pytest.mark.parametrize('report',[dt.date(2026,12,18),dt.date(2026,12,19),dt.date(2026,12,20),MON])
def test_exact_2351_to_2382(master,monkeypatch,report):
    writes=case(master,monkeypatch,report=report)
    r=tasks.task_stock_master()
    assert r['ok'],r
    assert len(writes)==1 and len(writes[0])==2382 and writes[0].code.is_unique
    assert writes[0].loc[writes[0].code.eq('3708'),'name'].tolist()==['上緯控股']
    assert sum(writes[0].name.map(master._tib_name))==31
    assert f'H260R14 TIB_REPORT {report} as_of {MON} remaining 0' in safe_tracking_message('stock_master',r['message'])

@pytest.mark.parametrize('report',[dt.date(2026,12,17),dt.date(2026,12,22)])
def test_outside_publication_window(master,monkeypatch,report):
    w=case(master,monkeypatch,report=report);r=tasks.task_stock_master()
    assert not r['ok'] and not w and 'OFFICIAL_BASE_INCOMPLETE' in r['message']

@pytest.mark.parametrize('kwargs',[{'omit':('7700',)}, {'rename':{'7700':'異名-創'}}, {'future':{'7700':'20261221'}}])
def test_old_roster_cannot_shrink_or_change_identity(master,monkeypatch,kwargs):
    w=case(master,monkeypatch,**kwargs);r=tasks.task_stock_master()
    assert not r['ok'] and not w,r

def test_current_roster_missing_one_must_not_publish(master,monkeypatch):
    w=case(master,monkeypatch,report=MON,omit=('7700',));r=tasks.task_stock_master()
    assert not r['ok'] and not w and 'remaining 1' in r['message'],r

def test_current_source_preferred_over_old(master,monkeypatch):
    w=case(master,monkeypatch,csv_report=MON,rename={'7700':'異名-創'});r=tasks.task_stock_master()
    assert r['ok'] and len(w[0])==2382 and 'TIB_REPORT 2026-12-21' in r['message'],r

def test_same_publication_date_conflict_blocks(master,monkeypatch):
    w=case(master,monkeypatch,csv_report=dt.date(2026,12,20),conflict=True);r=tasks.task_stock_master()
    assert not r['ok'] and not w and 'MARKET_MISMATCH' in r['message'],r

def test_identity_and_quote_clocks_not_relaxed(master,monkeypatch):
    case(master,monkeypatch)
    f,status=master._master_current_company_roster('上市',MON)
    assert f.empty and status!='VERIFIED'
    assert master._master_evidence_day(MON)==MON

def test_weekday_bound_not_arbitrary_three_days(master):
    assert master._master_roster_floor(MON)==dt.date(2026,12,18)
    assert master._master_roster_floor(dt.date(2026,12,22))==MON

def test_remote_unconfirmed_still_fails(master,monkeypatch):
    w=case(master,monkeypatch,remote=False);r=tasks.task_stock_master()
    assert not r['ok'] and len(w)==1 and 'REMOTE_UNVERIFIED' in r['message']
