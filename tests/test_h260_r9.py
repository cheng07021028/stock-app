"""R9: actual Page08 quote refresh + field scoped H241 writes and safe receipts."""
import pandas as pd
import pytest
from test_h241_github_records import env
import godpick_h241_github_records as h
import godpick_persistence_service as p
from godpick_h260_r9_quote_receipt import persistence_receipt,receipt_text,retry_class
from test_h258r26_quote_and_seal import refresh,row,NOW,ns

def projection(rows,n=19):
    v=pd.DataFrame([dict(r,推薦模式='display alias',私有欄位='never overwrite') for r in rows])
    v.attrs['h260r9_quote_patch']={'targets':[r['record_id'] for r in rows[:n]]}
    v.attrs['latest_refresh_summary']={'target':n,'success':n,'fail':0}
    for i in range(n):
        for k,val in {'最新價':108.,'最新價市場別':'上市','最新價資料日期':'2026-12-02','最新價資料時間':'13:30:00','最新價來源':'TWSE_OFFICIAL_DAILY_CLOSE_H190','最新更新時間':'2026-12-03 12:30:00','追蹤更新時間':'2026-12-03 12:30:00','最新價嘗試日期':'2026-12-02','最新價嘗試時間':'13:30:00','最新價嘗試來源':'TWSE_OFFICIAL_DAILY_CLOSE_H190','最新價更新狀態':'已更新｜行情日期已驗證'}.items():v.loc[i,k]=val
    return v

def save(v,signature=None):
    return h.sync_page08_latest_prices(v,expected_authority_signature=p.records_authority_signature() if signature is None else signature,recalc=ns['_recalc_row'],now=NOW)

def test_full_projection_rejection_then_exact_quote_cas(env):
    rows,head,store,calls,_=env
    v=projection(rows)
    old=p.save_records_sync_fast(v,expected_authority_signature=p.records_authority_signature())
    assert not old.permanent_ok and '原始推薦識別' in old.github_message
    assert not any(op=='PUT' for op,_ in calls)
    rep=save(v); assert rep.permanent_ok and rep.github_ok and rep.local_ok,rep.messages()
    got=p.read_local_json(p.RECORDS_FILE,[])[0]
    assert got[19:]==rows[19:] and len(got)==len(rows)
    assert all(r['最新價']==108 and r['推薦模式']==old['推薦模式'] and r['私有欄位']==old['私有欄位'] and r['推薦日期']==old['推薦日期'] for r,old in zip(got[:19],rows[:19]))
    assert store[p.RECORDS_STATE_FILE]['parent_payload_hash']==head['payload_hash']
    assert sum(1 for op,path in calls if op=='PUT' and path==p.RECORDS_STATE_FILE)==1

def test_actual_refresh_19_and_immutable_fields(monkeypatch):
    orig=[row(record_id=str(i),推薦模式='研究',私有欄位='原始') for i in range(19)]
    v,s,_=refresh(orig,(99.,'上市','OLD','2026-12-01','13:30:00'),{'2330':(108.,'上市','TWSE_OFFICIAL_DAILY_CLOSE_H190','2026-12-02','13:30:00')})
    assert s['success']==19 and s['archive_fallback']==19
    v['推薦模式']='display alias';v['推薦價格']=999;v['私有欄位']='bad'
    monkeypatch.setattr(h,'_base',lambda sig:(orig,{},'sha'))
    monkeypatch.setattr(h,'_commit',lambda base,head,sha,rows,removed,reason:rows)
    out=save(v,'sig');assert isinstance(out,list),out
    assert all(r['推薦價格']==90 and r['最新價']==108 and r['推薦模式']=='研究' and r['私有欄位']=='原始' and r['損益幅%']==20 for r in out)

@pytest.mark.parametrize('case',['missing','extra','duplicate','date','code','future','stale','count','patch','signature'])
def test_invalid_never_commits(monkeypatch,case):
    orig=[row(record_id=str(i),推薦模式='研究') for i in range(3)]
    v=projection(orig,3);sig='sig'
    if case=='missing':v=v.iloc[:-1]
    if case=='extra':v.loc[3]=v.iloc[0];v.loc[3,'record_id']='extra'
    if case=='duplicate':v.loc[1,'record_id']='0'
    if case=='date':v.loc[0,'推薦日期']='2026-12-01'
    if case=='code':v.loc[0,'股票代號']='1234'
    if case=='future':v.loc[0,'最新價資料日期']='2026-12-04'
    if case=='stale':v.loc[0,'最新價資料日期']='2026-12-01'
    if case=='count':v.attrs['latest_refresh_summary']['success']=2
    if case=='patch':v.attrs.pop('h260r9_quote_patch')
    if case=='signature':sig=''
    monkeypatch.setattr(h,'_base',lambda sig:(orig,{},'sha'))
    monkeypatch.setattr(h,'_commit',lambda *a:pytest.fail('must not commit'))
    assert not save(v,sig).permanent_ok

def test_rejected_price_does_not_change_quote_tuple(monkeypatch):
    orig=[row(record_id='a',推薦模式='研究')]
    v,s,_=refresh(orig,(99.,'上市','STALE','2026-12-01','13:30:00'))
    monkeypatch.setattr(h,'_base',lambda sig:(orig,{},'sha'))
    monkeypatch.setattr(h,'_commit',lambda base,head,sha,rows,removed,reason:rows)
    out=save(v,'sig');assert isinstance(out,list),out
    assert all(out[0][k]==orig[0][k] for k in h._QUOTE_FIELDS)
    assert out[0]['最新價嘗試來源']=='STALE'

@pytest.mark.parametrize('msg,code,kind',[('H241 禁止修改原始推薦識別','IDENTITY_CONFLICT','AUTHORITY_CONFLICT'),('權威檔已被遠端更新','AUTHORITY_CONFLICT','AUTHORITY_CONFLICT'),('H241 HTTP 403 secret123','PERMISSION','PERMISSION'),('HTTP 429 secret123','RATE_LIMIT','REMOTE_RATE_LIMIT'),('H241 GitHub 提交未確認 HTTP 409','REMOTE_UNCONFIRMED','DURABILITY_ONLY')])
def test_receipt_redacted(msg,code,kind):
    r=persistence_receipt({'github_message':msg},False)
    assert r['status']==code and retry_class(r)==kind and 'secret123' not in receipt_text(r)

def test_strict_receipt():
    r=persistence_receipt({'local_ok':True,'github_ok':True,'permanent_ok':True},True)
    assert r['status']=='VERIFIED'
    assert persistence_receipt({'local_ok':False,'github_ok':True,'permanent_ok':True},False)['status']=='LOCAL_UNCONFIRMED'
    assert persistence_receipt({},True)['status']=='REPORT_MISSING'
