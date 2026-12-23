"""R21 replay of 12/22 provider outage; no real network or trade changes."""
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock
import pytest
import requests
import godpick_super_ai_market_context as m
import godpick_h260_r18_evidence as e
import godpick_h248_retry_policy as retry
import godpick_h259r14_closed_loop as deps
import godpick_h259r12_research_audit as audit
import godpick_h212_data_recovery as d
from test_h260_r18 import learning, NOW, SLOT, DAY
from test_h260_r16 import context, set_sources

D='2026-12-22'; ROC='115/12/22'; CLOCK=datetime.fromisoformat(D+'T22:08:00+08:00')
FIELDS=['代號','前資餘額','資餘額','前券餘額','券餘額']
def records(n=828, day=D):
    return [dict(Date=day,SecuritiesCompanyCode=str(i),MarginPurchaseBalancePreviousDay='100',MarginPurchaseBalance='120',ShortSaleBalancePreviousDay='4',ShortSaleBalance='2') for i in range(3000,3000+n)]
def resp(data=None,content=b''):
    return SimpleNamespace(raise_for_status=lambda:None,json=lambda:data,content=content)

def test_actual_outage_sequence_recovers_only_with_current_official_rows(monkeypatch):
    calls=[]
    def get(url,**kwargs):
        calls.append((url,kwargs))
        if len(calls)<=2:raise requests.exceptions.ConnectionError('simulated')
        if len(calls)<=4:raise requests.exceptions.Timeout('simulated')
        return resp(records())
    monkeypatch.setattr(m.requests,'get',get)
    result,msg=m.fetch_tpex_margin(expected_day=D)
    assert len(result)==828 and m._tpex_day(result)==D and len(calls)==5
    assert calls[-1][0]==m.TPEX_MARGIN_URL and '限次恢復成功' in msg
    assert result['3000']['融資增減張']==20

@pytest.mark.parametrize('mode',['stale','empty','timeout','denied','rate','tls'])
def test_recovery_fails_closed(monkeypatch,mode):
    calls=[]
    def get(url,**kwargs):
        calls.append(url)
        if mode in ('denied','rate'):
            exc=requests.HTTPError();exc.response=SimpleNamespace(status_code=403 if mode=='denied' else 429);raise exc
        if mode=='tls':raise requests.exceptions.SSLError()
        if len(calls)<5 or mode=='timeout':raise requests.exceptions.Timeout()
        return resp(records(day='2026-12-21') if mode=='stale' else [])
    monkeypatch.setattr(m.requests,'get',get)
    result,msg=m.fetch_tpex_margin(expected_day=D)
    assert not result and 'failed' in msg
    assert len(calls)==(1 if mode in ('denied','rate','tls') else 5)

@pytest.mark.parametrize('mode',['title','row','mixed','stale_title','footer','bad_row','no_date','label','cp950'])
def test_csv_response_date_contract(mode):
    pre='115年12月22日 上櫃股票融資融券餘額\n' if mode not in ('row','no_date','footer','label') else ''
    if mode=='stale_title':pre='115年12月21日 上櫃股票融資融券餘額\n'
    if mode=='label':pre='資料日期,20261222\n'
    date_col=mode in ('row','mixed','stale_title','bad_row')
    f=','.join((['資料日期'] if date_col else [])+FIELDS)
    rows=[]
    for i in range(35):
        day='115/12/21' if mode=='mixed' and i==34 else '' if mode=='bad_row' and i==34 else ROC
        rows.append(','.join(([day] if date_col else [])+[str(3000+i),'100','120','4','2']))
    text=pre+f+'\n'+'\n'.join(rows)+ ('\n115年12月22日 上櫃股票融資融券餘額' if mode=='footer' else '')
    got=m._dated_tpex_csv(text.encode('cp950' if mode=='cp950' else 'utf-8-sig'),D)
    assert len(got)==(35 if mode in ('title','row','label','cp950') else 0)
    if got:assert m._tpex_day(got)==D

@pytest.mark.parametrize('rowday',[D,ROC,'2026-12-21',''])
def test_json_row_date_not_overwritten(rowday):
    report={'date':D,'fields':['Date']+FIELDS,'data':[[rowday,str(3000+i),100,120,4,2] for i in range(35)]}
    assert len(m._dated_tpex_report(report,D))==(35 if rowday in (D,ROC) else 0)

def test_csv_export_format_fallback(monkeypatch):
    calls=[]
    text='115年12月22日 上櫃股票融資融券餘額\n'+','.join(FIELDS)+'\n'+'\n'.join(f'{3000+i},100,120,4,2' for i in range(35))
    def get(url,**kw):
        calls.append(kw.get('params',{}).get('o','openapi'))
        return resp(records(day='2026-12-21')) if len(calls)==1 else resp({},content=text.encode('utf-8') if calls[-1]=='csv' else b'<html>')
    monkeypatch.setattr(m.requests,'get',get)
    result,msg=m.fetch_tpex_margin(expected_day=D)
    assert calls==['openapi','json','data','csv'] and len(result)==35 and 'CSV備援' in msg

def test_same_day_nda_only_recheck_requires_fresh_raw_proof(monkeypatch,tmp_path):
    r=learning();a=r['details']['h259r14_dependencies'];a.update(issues=['N_DAY_EVIDENCE_PENDING'],raw_ready=False,market_ready=True,current_audit={'status':'AUDITED','calendar':{'latest':DAY},'due_missing_periods':1,'unknown_periods':0})
    a['market_review'].update(status='SEALED_RESEARCH_ONLY')
    r=e.annotate_learning(r);w=e.learning_wait_receipt(r)
    assert w['scope']=='NDAY_ONLY_VERIFIED_LEARNING_RECHECK' and r['warning']
    js={};retry.record_result('feedback_learning',js,r,{'status':'WARNING','finished_at':'2026-12-22T15:10:00+08:00','batch_id':'123.1'},SLOT)
    js.update(last_status='WARNING',last_slot='2026-12-22 15:00',retry_pending=True)
    monkeypatch.setattr(deps,'archive_status',lambda *a:{'paired_ready':True,'latest':DAY})
    monkeypatch.setattr(audit,'market_review',lambda *a,**kw:{'status':'SEALED_RESEARCH_ONLY','snapshot_day':DAY,'snapshot_asof':'2026-12-22T07:13:00+08:00'})
    mck=Mock(return_value=False);monkeypatch.setattr(e,'current_raw_ready',mck)
    assert not e.ready_for_recheck(tmp_path,js,SLOT,NOW)
    mck.return_value=True;assert e.ready_for_recheck(tmp_path,js,SLOT,NOW)
    assert mck.call_count==2

@pytest.mark.parametrize('n,k,missing,expected',[(20000,18999,1001,True),(883,824,59,True),(883,824,58,False),(883,839,44,False)])
def test_exact_pair_recovery_priority(monkeypatch,tmp_path,n,k,missing,expected):
    import godpick_h258_calendar as cal
    import godpick_h206_market_gap as market
    # 18,999/20,000 rounds to 95.00, but actual count is below threshold.
    codes=[str(3000+i) for i in range(missing)]
    s={'day':D,'previous_day':'2026-12-21','coverage':{'TPEX':{'主檔一般股':n,'雙日有價':k,'雙日覆蓋率%':round(100*k/n,2),'缺價代號':{'前日缺價':[], '當日缺價':codes}}}}
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':True,'latest':D})
    monkeypatch.setattr(market,'build',lambda *a:s)
    monkeypatch.setattr(d,'gaps',lambda *a:{'day_queue':[],'coverage':{},'archive_errors':[]})
    monkeypatch.setattr(d.ar,'_get',lambda *a:{})
    monkeypatch.setattr(d.ar,'save_supplement',lambda *a:0)
    out=d.repair(tmp_path,CLOCK,budget=1,http=object(),pause=0)
    assert bool(out['h206_priority_days']) is expected
    assert out['requests']==int(expected)

@pytest.mark.parametrize('recover',[True,False])
def test_full_superai_refresh_replay_persists_only_complete_snapshot(monkeypatch,recover):
    """Replay CSV failure at the shared refresh boundary, not only parser."""
    import godpick_durability_service as dur
    ctx=context(D); stocks=ctx['margin_by_stock']
    monkeypatch.setattr(m,'_today',lambda:CLOCK)
    monkeypatch.setattr(m,'fetch_twse_margin',lambda **kw:({k:v for k,v in stocks.items() if v['市場別']=='上市'},{'TWSE融資券資料日期':D},'TWSE margin 1068'))
    monkeypatch.setattr(m,'fetch_taifex_context',lambda **kw:(ctx['taifex'],[]))
    calls=[]
    def get(url,**kwargs):
        calls.append(url)
        if len(calls)<=2:raise requests.exceptions.ConnectionError()
        if len(calls)<=4 or not recover:raise requests.exceptions.Timeout()
        return resp(records())
    monkeypatch.setattr(m.requests,'get',get)
    monkeypatch.setattr(m,'_r16_remote_verified',lambda now:(None,None,'NO_CURRENT_PROOF'))
    writer=Mock(return_value=(True,'verified'));monkeypatch.setattr(dur,'persist_json_permanent',writer)
    data,diag=m.refresh_super_ai_market_context(unattended=True)
    assert len(calls)==5
    assert data['source_coverage']['TPEx融資券檔數']==(828 if recover else 0)
    assert data['h188_refresh']['persistence']==('REMOTE_CONFIRMED' if recover else 'NOT_SAVED')
    assert writer.call_count==int(recover)
    if recover:assert writer.call_args.kwargs['require_remote'] is True

def test_recovery_receipt_survives_safe_export():
    from godpick_h250r6_monitor import superai_evidence_suffix,safe_tracking_message
    ev={'verified':True,'stock_count':1896,'tpex_count':828,'margin_day':D,'tpex_margin_day':D,'margin_expected_day':D,'pcr_day':D,'futures_day':D,'taifex_expected_day':D,'reasons':[]}
    diag=['H260R21 TPEx官方限次恢復成功 828檔／'+D]
    s=superai_evidence_suffix(ev,{'persistence':'REMOTE_CONFIRMED'},diag)
    assert 'H260R21 TPEX_RECOVERY_PROBE rows 828 day '+D in safe_tracking_message('super_ai_context',s)
    ev['tpex_count']=827
    assert 'RECOVERY_PROBE' not in superai_evidence_suffix(ev,{'persistence':'REMOTE_CONFIRMED'},diag)
