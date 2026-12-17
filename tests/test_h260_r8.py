"""Reproduce the 2026-12-17 effective-date overlap, not a live provider test."""
import datetime as dt
import csv, io, json
import pandas as pd
import pytest
from test_h260_r6 import master
import godpick_auto_update_tasks as tasks
from godpick_h250r6_monitor import safe_tracking_message, master_transition_suffix

D=dt.date(2026,12,17)
C={'7843':'英柏得','7861':'貝爾威勒','7901':'大大寬頻'}
def isin_row(c,n,day):
    return '<tr>'+''.join(f'<td>{x}</td>' for x in [c+'　'+n,'TW0000000000',day,'上市','半導體業','ESVUFR',''])+'</tr>'
def isin_table():
    return '<table>'+''.join(isin_row(str(i),'上市'+str(i),'2020/01/01') for i in range(1000,2101))+''.join(isin_row(c,n,'2026/12/18') for c,n in C.items())+'</table>'
def primary(monkeypatch,master,day=D,*,wrong=False,absent=False,stale_esb=False,remote=True):
    monkeypatch.setattr(master,'_master_today',lambda:day)
    o=[{'SecuritiesCompanyCode':str(i),'CompanyAbbreviation':'上櫃'+str(i),'SecuritiesIndustryCode':'24'} for i in range(4000,4900)]
    r=[{'SecuritiesCompanyCode':str(i),'CompanyAbbreviation':'興櫃'+str(i),'SecuritiesIndustryCode':'24'} for i in range(7000,7373)]
    if (day==D and not absent) or stale_esb:
        r.extend({'SecuritiesCompanyCode':c,'CompanyAbbreviation':('異名' if wrong and c=='7843' else n),'SecuritiesIndustryCode':'24'} for c,n in C.items())
    def read(u):
        if 'isin' in u:return isin_table()
        if u.endswith('_O'):return json.dumps(o)
        if u.endswith('_R'):return json.dumps(r)
        pytest.fail('no secondary network call expected')
    monkeypatch.setattr(master,'_master_read',read)
    monkeypatch.setattr(master,'_load_stock_master_cache_from_repo',lambda:pd.DataFrame([dict(code=c,name=n,market='興櫃') for c,n in C.items()]))
    monkeypatch.setattr(master,'_overlay_repo_seed',lambda f,s:(f,0))
    monkeypatch.setattr(master,'_apply_yahoo_primary_categories',lambda f,**kw:(f,{}))
    monkeypatch.setattr(master,'_apply_master_overrides',lambda f:f)
    writes=[]
    monkeypatch.setattr(master,'_save_master_cache_to_repo',lambda f,**kw:(writes.append((f.copy(),kw)) or (remote,'VERIFIED' if remote else 'REMOTE_UNVERIFIED')))
    return writes

@pytest.mark.parametrize('day,expected',[(D,'興櫃'),(D+dt.timedelta(days=1),'上市')])
def test_real_codes_date_boundary(master,monkeypatch,day,expected):
    writes=primary(monkeypatch,master,day)
    result=tasks.task_stock_master();assert result['ok'],result
    assert len(writes)==1 and writes[0][1]=={'sync_github':True,'require_remote':True}
    f=writes[0][0];assert len(f)==2377 and f.code.is_unique
    assert set(f[f.code.isin(C)].market)=={expected}
    safe=safe_tracking_message('stock_master',result['message'])
    if day==D:
        assert 'TWSE future 3 7843@2026-12-18,7861@2026-12-18,7901@2026-12-18' in safe
    else:assert 'H260R8 EFFECTIVE' not in safe

@pytest.mark.parametrize('kw',[{'wrong':True},{'absent':True}])
def test_future_row_does_not_hide_identity_conflict_or_loss(master,monkeypatch,kw):
    writes=primary(monkeypatch,master,**kw)
    result=tasks.task_stock_master();assert not result['ok'] and 'IDENTITY_CONFLICT' in result['message'] and not writes

def test_remote_unverified_stays_failed(master,monkeypatch):
    writes=primary(monkeypatch,master,remote=False)
    r=tasks.task_stock_master();assert not r['ok'] and 'REMOTE_UNVERIFIED' in r['message'] and len(writes)==1

def test_isin_invalid_date(master,monkeypatch):
    monkeypatch.setattr(master,'_master_read',lambda u:'<table>'+isin_row('7843','英柏得','')+'</table>')
    f,d=master._fetch_twse_isin_base();assert f.empty and d['error']=='DATE_INVALID'

def test_isin_duplicate_not_silently_dropped(master,monkeypatch):
    monkeypatch.setattr(master,'_master_read',lambda u:'<table>'+isin_row('7843','英柏得','2020/01/01')*2+'</table>')
    f,d=master._fetch_twse_isin_base();assert f.empty and d['error']=='DUPLICATE'

def roster(mode='上市',bad=None):
    f=io.StringIO(); fields=['出表日期','公司代號','公司簡稱','產業別','上市日期' if mode=='上市' else '上櫃日期'];w=csv.writer(f);w.writerow(fields)
    for i in range(1000,1900):w.writerow(['1151217',str(i),'測試'+str(i),'24','1090101'])
    w.writerow(['1151217','7843','英柏得','24','1151218'])
    if mode=='上市':w.writerow(['1151217','910322','康師傅-DR','24','0981216'])
    if bad:w.writerow(['1151217',bad,'異常','24','1090101'])
    return f.getvalue()

@pytest.mark.parametrize('mode',['上市','上櫃'])
def test_csv_effective_date_and_scope(master,mode):
    f,day,_=master._parse_tpex_roster(roster(mode),mode,csv_source=True,today=D)
    assert len(f)==900 and day==str(D) and '7843' not in set(f.code)
    assert f.attrs['future_listings'][0]['effective_day']=='2026-12-18'
    assert f.attrs['excluded_tdr']==(['910322'] if mode=='上市' else [])

@pytest.mark.parametrize('code',['7843A','123456','910123'])
def test_unknown_nonstock_format_remains_blocked(master,code):
    with pytest.raises(ValueError,match='BAD_ROWS'):master._parse_tpex_roster(roster(bad=code),'上市',csv_source=True,today=D)

def test_transition_receipt_whitelist():
    assert not master_transition_suffix({'TWSE':{'count':1,'rows':[{'code':'secret','effective_day':'2026-12-18'}]}})

@pytest.mark.parametrize('text',['510209','0510209','51/02/09','19620209','1962/02/09'])
def test_historical_listing_date_formats(master,text):
    assert master._master_roster_day(text)==dt.date(1962,2,9)

@pytest.mark.parametrize('still_duplicate',[False,True])
def test_effective_day_stale_esb_needs_independent_proof(master,monkeypatch,still_duplicate):
    day=D+dt.timedelta(days=1)
    writes=primary(monkeypatch,master,day,stale_esb=True)
    read_primary=master._master_read
    def read(url):
        if not url.endswith('.csv'):return read_primary(url)
        suffix=url.rsplit('_',1)[-1].split('.')[0]
        start,end,prefix={'L':(1000,2101,'上市'),'O':(4000,4900,'上櫃'),'R':(7000,7373,'興櫃')}[suffix]
        out=io.StringIO();w=csv.writer(out);w.writerow(['出表日期','公司代號','公司簡稱','產業別','上櫃日期' if suffix=='O' else '上市日期'])
        for i in range(start,end):w.writerow(['1151218',str(i),prefix+str(i),'24','1090101'])
        if suffix=='L' or (suffix=='R' and still_duplicate):
            for c,n in C.items():w.writerow(['1151218',c,n,'24','1151218' if suffix=='L' else '1140701'])
        if suffix=='L':w.writerow(['1151218','910322','康師傅-DR','24','981216'])
        return out.getvalue()
    monkeypatch.setattr(master,'_master_read',read)
    result=tasks.task_stock_master()
    if still_duplicate:
        assert not result['ok'] and not writes and 'PROOF_CONFLICT' in result['message']
    else:
        assert result['ok'] and len(writes)==1 and len(writes[0][0])==2377
        assert set(writes[0][0][writes[0][0].code.isin(C)].market)=={'上市'}
