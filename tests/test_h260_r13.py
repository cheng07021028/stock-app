"""Weekend regression on the 3708 lifecycle and 31 missing TIB rows.
All provider responses and writes are mocked; no production data mutations.
"""
import datetime as dt
import json
import pandas as pd
import pytest
from test_h260_r6 import master, csv_text
from test_h260_r10 import fixture
from test_h260_r7 import simulate
from godpick_h250r6_monitor import safe_tracking_message
import godpick_auto_update_tasks as tasks

FRIDAY=dt.date(2026,12,18)
SAT=FRIDAY+dt.timedelta(days=1)
SUN=FRIDAY+dt.timedelta(days=2)
MON=FRIDAY+dt.timedelta(days=3)

@pytest.mark.parametrize('day',[SAT,SUN])
@pytest.mark.parametrize('old',[True,False])
def test_weekend_3708_same_friday_evidence(master,monkeypatch,day,old):
    w=fixture(master,monkeypatch,day=day,old=old,override=True)
    read=master._master_read
    def provider(url):
        raw=read(url)
        if 'STOCK_DAY_ALL' in url:
            rows=json.loads(raw)
            for r in rows:r['Date']='20261218'
            return json.dumps(rows)
        return raw
    monkeypatch.setattr(master,'_master_read',provider)
    r=tasks.task_stock_master()
    assert r['ok'],r
    assert len(w)==1 and w[0].code.is_unique
    assert w[0].loc[w[0].code.eq('3708'),['market','name']].values.tolist()==[['上市','上緯投控']]
    assert f'H260R13 CLOCK as_of {day} quote_day {FRIDAY}' in safe_tracking_message('stock_master',r['message'])

@pytest.mark.parametrize('as_of,expected',[(FRIDAY,FRIDAY),(SAT,FRIDAY),(SUN,FRIDAY),(MON,MON),(dt.date(2027,1,2),dt.date(2026,12,31))])
def test_clock_does_not_walk_back_unverified_sessions(master,as_of,expected):
    assert master._master_evidence_day(as_of)==expected

@pytest.mark.parametrize('report,accepted',[(FRIDAY,True),(SAT,True),(SUN,False),(FRIDAY-dt.timedelta(days=1),False)])
def test_company_report_boundary(master,report,accepted):
    raw=csv_text(day=report.strftime('%Y%m%d'))
    if accepted:
        f,d,_=master._master_dated_company_proof(raw,'上櫃',csv_source=True,as_of=SAT)
        assert len(f)==900 and d==str(report) and f.attrs['verified_report_day']==str(report)
    else:
        with pytest.raises(ValueError,match='DATE_STALE|DATE_FUTURE'):
            master._master_dated_company_proof(raw,'上櫃',csv_source=True,as_of=SAT)

def test_prior_report_does_not_promote_weekend_effective_row(master):
    rows=[{'SecuritiesCompanyCode':str(i),'CompanyAbbreviation':'測試'+str(i),'SecuritiesIndustryCode':'24','Date':'20261218','DateOfListing':'20200101'} for i in range(1000,1900)]
    rows.append(dict(rows[0],SecuritiesCompanyCode='3708',DateOfListing='20261219'))
    f,d,_=master._master_dated_company_proof(json.dumps(rows),'上市',csv_source=False,as_of=SAT)
    assert '3708' not in set(f.code) and d==str(FRIDAY)

@pytest.mark.parametrize('report',[FRIDAY,FRIDAY-dt.timedelta(days=1)])
def test_weekend_3708_company_fallback(master,monkeypatch,report):
    w=fixture(master,monkeypatch,day=SAT,quote=False,company=True)
    read=master._master_read
    def provider(url):
        raw=read(url)
        if 't187ap03_L' in url:
            rows=json.loads(raw)
            for r in rows:r['Date']=report.strftime('%Y%m%d')
            return json.dumps(rows)
        return raw
    monkeypatch.setattr(master,'_master_read',provider)
    result=tasks.task_stock_master()
    assert result['ok']==(report==FRIDAY),result
    assert bool(w)==(report==FRIDAY)

@pytest.mark.parametrize('mixed',[False,True])
def test_cross_market_reports_same_vintage(master,monkeypatch,mixed):
    w=simulate(master,monkeypatch)
    monkeypatch.setattr(master,'_master_today',lambda:SAT)
    read=master._master_read
    def provider(url):
        raw=read(url)
        # Preserve all fixture membership and change only official report date.
        lines=raw.splitlines(); d='20261219' if mixed and url.endswith('_L.csv') else '20261218'
        return '\n'.join([lines[0]]+[d+','+l.split(',',1)[1] for l in lines[1:]])+'\n'
    monkeypatch.setattr(master,'_master_read',provider)
    result=tasks.task_stock_master()
    assert result['ok']==(not mixed),result
    assert bool(w)==(not mixed)

@pytest.mark.parametrize('available',[True,False])
def test_weekend_2382_stock_pool_no_silent_tib_loss(master,monkeypatch,available):
    w=fixture(master,monkeypatch,day=SAT,stale=True)
    read=master._master_read
    # Full actual-size simulated pool: 1071 base TWSE + 1 lifecycle + 31 TIB,
    # 903 TPEX, 376 ESB. Match the reported 2382 stock master.
    base_codes=range(1000,2071)
    tib_codes=range(7700,7731)
    prior=pd.DataFrame([dict(code=str(i),name='上市'+str(i),market='上市') for i in base_codes]+[dict(code='3708',name='上緯投控',market='上市')]+[dict(code=str(i),name='創新'+str(i)+'-創',market='上市') for i in tib_codes]+[dict(code=str(i),name='上櫃'+str(i),market='上櫃') for i in range(4000,4903)]+[dict(code=str(i),name='興櫃'+str(i),market='興櫃') for i in range(7000,7376)])
    assert len(prior)==2382
    monkeypatch.setattr(master,'_load_stock_master_cache_from_repo',lambda:prior)
    from test_h260_r8 import isin_row
    def provider(url):
        if 'isin' in url:return '<table>'+''.join(isin_row(str(i),'上市'+str(i),'2020/01/01') for i in base_codes)+isin_row('3708','上緯控股','2026/12/21')+'</table>'
        if url.endswith('_O'):return json.dumps([dict(SecuritiesCompanyCode=str(i),CompanyAbbreviation='上櫃'+str(i),SecuritiesIndustryCode='24') for i in range(4000,4903)])
        if 't187ap03_L' in url:
            if not available:raise master._RosterRejected('HTTP_503')
            rows=[dict(SecuritiesCompanyCode=r.code,CompanyAbbreviation=r.name,SecuritiesIndustryCode='24',Date='20261218',DateOfListing='20200101') for r in prior[prior.market.eq('上市')].itertuples()]
            return json.dumps(rows)
        return read(url)
    monkeypatch.setattr(master,'_master_read',provider)
    r=tasks.task_stock_master()
    if available:
        assert r['ok'],r
        assert len(w)==1 and len(w[0])==2382 and w[0].code.is_unique
        assert 'H260R11 TIB VERIFIED official 31 restored 31' in r['message']
    else:
        assert not r['ok'] and not w and 'OFFICIAL_BASE_INCOMPLETE' in r['message'],r
        assert 'H260R11 TIB PENDING' in r['message']


def test_midnight_during_classification_never_writes(master,monkeypatch):
    w=fixture(master,monkeypatch,day=FRIDAY)
    clock=[FRIDAY]
    monkeypatch.setattr(master,'_master_today',lambda:clock[0])
    def classify(frame,**kw):
        clock[0]=SAT
        return frame,{}
    monkeypatch.setattr(master,'_apply_yahoo_primary_categories',classify)
    r=tasks.task_stock_master()
    assert not r['ok'] and not w and 'OFFICIAL_BASE_INCOMPLETE' in r['message']

@pytest.mark.parametrize('report',[FRIDAY,SAT,SUN])
def test_sunday_accepts_dated_weekend_publication(master,report):
    f,d,_=master._master_dated_company_proof(csv_text(day=report.strftime('%Y%m%d')),'上櫃',csv_source=True,as_of=SUN)
    assert len(f)==900 and d==str(report)
