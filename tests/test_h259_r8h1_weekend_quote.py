"""Synthetic 12-record weekend fixture, no production records or network."""
from datetime import date, datetime, timezone, timedelta
from pathlib import Path
from types import SimpleNamespace
import ast
import pytest
import pandas as pd
import godpick_h258r26_quote_truth as q

@pytest.mark.parametrize('today,rec,day,old,verified,expected',[
 ('2026-12-13','2026-12-13','2026-12-11','','2026-12-11','WAIT_NEW_TRADE'),
 ('2026-12-12','2026-12-12','2026-12-11','','2026-12-11','WAIT_NEW_TRADE'),
 ('2026-12-13','2026-12-13','2026-12-11','','','STALE_DATE'),
 ('2026-12-13','2026-12-13','2026-12-10','','2026-12-11','STALE_DATE'),
 ('2026-12-13','2026-12-13','2026-12-11','2026-12-12','2026-12-11','STALE_DATE'),
 ('2026-12-14','2026-12-14','2026-12-11','','2026-12-11','STALE_DATE'),
 ('2026-12-13','2026-12-13','2026-12-14','','2026-12-14','FUTURE_QUOTE'),
 ('2026-12-13','2026-12-10','2026-12-11','','2026-12-11',''),
 ('2026-12-13','2026-12-12','2026-12-11','','2026-12-11','WAIT_NEW_TRADE'),
 ('2026-12-14','2026-12-13','2026-12-14','','2026-12-14',''),
 ('2026-12-13','2026-12-13','','','','DATE_UNVERIFIED'),
])
def test_classification(today,rec,day,old,verified,expected):
 assert q.quote_rejection(100,day,'13:30:00',old,'',rec,today,now_time='23:00:00',verified_completed_day=verified)==expected

@pytest.mark.parametrize('price',[None,0,float('nan'),float('inf'),-1,True])
def test_invalid_price_not_wait(price):
 assert q.quote_rejection(price,'2026-12-11','13:30:00','','','2026-12-13','2026-12-13',verified_completed_day='2026-12-11')=='NO_VALID_PRICE'

def load_refresh(monkeypatch, verified=True, mismatch=False, sunday=True):
 path=Path(__file__).resolve().parents[1]/'pages/8_股神推薦紀錄.py'
 f=next(n for n in ast.parse(path.read_text(encoding='utf-8')).body if isinstance(n,ast.FunctionDef) and n.name=='_refresh_latest_prices')
 now=datetime(2026,12,13 if sunday else 14,23,0,tzinfo=timezone(timedelta(hours=8)))
 day='2026-12-11' if sunday else '2026-12-14'
 official={str(i):(100.,'上櫃' if mismatch and i>=9 else '上市','TWSE_OFFICIAL_DAILY_CLOSE_H190',day,'13:30:00') for i in range(12)}
 monkeypatch.setattr(q,'official_backup',lambda **kw:(official,'VERIFIED' if verified else 'OFFICIAL_ARCHIVE_UNVERIFIED'))
 env=dict(pd=pd,st=SimpleNamespace(session_state={}),_k=lambda k:k,_safe_str=lambda v:str(v or ''),_safe_float=lambda v:float(v) if v is not None and v!='' else None,_normalize_code=lambda v:str(v or ''),_normalize_quote_date_v176=lambda v:v or '',_normalize_quote_time_v176=lambda v:v or '',_tw_now=lambda:now,_tw_today=lambda:now.date(),_now_text=lambda:now.isoformat(),_recalc_row=lambda r:r,_ensure_godpick_record_columns=lambda df:df,_batch_latest_quotes=lambda rows:{r['股票代號']:(100.,'上市','ONLINE',day,'13:29:00') for r in rows},LATEST_PRICE_PNL_FIX_VERSION='test')
 exec(compile(ast.Module(body=[f],type_ignores=[]),str(path),'exec'),env)
 return env['_refresh_latest_prices']

def records():
 return pd.DataFrame([{'股票代號':str(i),'市場別':'上市','推薦日期':'2026-12-10' if i<9 else '2026-12-13','最新價':99.,'最新價資料日期':'','最新價資料時間':'','最新價來源':'','推薦價':98.} for i in range(12)])

@pytest.mark.parametrize('verified,mismatch,waiting,stale',[(True,False,3,0),(False,False,0,3),(True,True,0,3)])
def test_real_page_function_weekend(monkeypatch,verified,mismatch,waiting,stale):
 update=load_refresh(monkeypatch,verified,mismatch); out=update(records()); s=out.attrs['latest_refresh_summary']
 assert (s['target'],s['success'],s['fail'],s['waiting_new_trade'],s['stale_quote'],s['actual_failure'])==(12,9,3,waiting,stale,stale)
 assert s['preserved_old_price']==3
 assert out.iloc[9:]['最新價'].tolist()==[99.]*3
 assert out.iloc[9:]['最新價資料日期'].tolist()==['']*3
 assert out.iloc[9:]['最新價來源'].tolist()==['']*3
 assert out.iloc[9:]['推薦價'].tolist()==[98.]*3
 assert out.iloc[9:]['最新價嘗試日期'].tolist()==['2026-12-11']*3

def test_next_session_updates_all(monkeypatch):
 out=load_refresh(monkeypatch,sunday=False)(records());s=out.attrs['latest_refresh_summary']
 assert (s['success'],s['waiting_new_trade'],s['actual_failure'])==(12,0,0)
 assert out.iloc[9:]['最新價資料日期'].tolist()==['2026-12-14']*3
