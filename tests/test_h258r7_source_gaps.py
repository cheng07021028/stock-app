"""H258R7: official response dates and bounded targeted archive recovery."""
from datetime import datetime,timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
from unittest.mock import patch
import json
import pytest
import godpick_super_ai_market_context as m
import godpick_h166_operational_readiness as readiness
import godpick_h250r7_tracking as tracking
from tools import h250r10_gap_repair as gap
import test_h250r7_tracking as fixture

DAY='2026-12-01'
NOW=datetime(2026,12,1,22,tzinfo=ZoneInfo('Asia/Taipei'))
def rows(day=DAY,n=35):
    return [dict(Date=day,SecuritiesCompanyCode=str(3000+i),MarginPurchaseBalancePreviousDay='100',MarginPurchaseBalance='120',ShortSaleBalancePreviousDay='4',ShortSaleBalance='2') for i in range(n)]
class Response:
    def __init__(self, payload=None, content=b''):self.payload=payload;self.content=content
    def raise_for_status(self):pass
    def json(self):return self.payload

def test_current_english_balance_fields(monkeypatch):
    monkeypatch.setattr(m.requests,'get',lambda *a,**k:Response(rows()))
    data,msg=m.fetch_tpex_margin(expected_day=DAY)
    assert len(data)==35 and data['3000']['融資增減張']==20 and data['3000']['融券增減張']==-2 and m._tpex_day(data)==DAY

def test_duplicate_conflicting_and_missing_balances_rejected():
    a=rows(n=4);a[1]['MarginPurchaseTodayBalance']='121';a[2].pop('ShortSaleBalance');a[3]['MarginPurchaseBalance']='-1'
    assert set(m._parse_tpex_margin_rows(a+[dict(a[0])]))==set()

def test_old_openapi_dated_report_fallback(monkeypatch):
    fields=['代號','前資餘額','資餘額','前券餘額','券餘額']
    report={'date':'115/12/01','fields':fields,'data':[[str(3000+i),'100','120','4','2'] for i in range(35)]}
    seen=[]
    def get(url,**kw):
        seen.append((url,kw));return Response(rows('2026-11-30') if len(seen)==1 else report)
    monkeypatch.setattr(m.requests,'get',get)
    data,msg=m.fetch_tpex_margin(expected_day=DAY)
    assert len(data)==35 and '指定日備援' in msg and len(seen)==2 and seen[1][1]['params']['d']=='115/12/01'

def test_stale_missing_date_and_csv_fallback(monkeypatch):
    seen=[]
    csv='資料日期,代號,前資餘額,資餘額,前券餘額,券餘額\n'+'\n'.join(f'115/12/01,{3000+i},100,120,4,2' for i in range(35))
    def get(url,**kw):
        seen.append(url)
        return Response(rows('2026-11-30')) if len(seen)==1 else Response({'fields':['代號'],'data':[['3000']]}) if len(seen)==2 else Response(content=csv.encode('utf-8-sig'))
    monkeypatch.setattr(m.requests,'get',get)
    data,msg=m.fetch_tpex_margin(expected_day=DAY)
    assert len(data)==35 and len(seen)==3 and 'CSV備援' in msg

def test_all_stale_never_claim_current(monkeypatch):
    monkeypatch.setattr(m.requests,'get',lambda *a,**kw:Response(rows('2026-11-30')))
    data,msg=m.fetch_tpex_margin(expected_day=DAY)
    assert not data and 'failed' in msg

def test_readiness_recounts_tpex_dates():
    stocks=m._parse_tpex_margin_rows(rows());stocks.update({str(1000+i):{'市場別':'上市'} for i in range(100)})
    context={'margin_by_stock':stocks,'market_margin':{'TWSE融資券資料日期':DAY,'TPEx融資券資料日期':DAY},'source_coverage':{'margin_schema':'H258R7_DATED_BOTH_MARKETS','TPEx融資券檔數':35,'TPEx資料日':DAY},'taifex':{'TAIFEX_PCR資料日期':DAY,'TAIFEX期貨資料日期':DAY}}
    with patch('godpick_h158_taifex_openapi.complete',return_value=True):
        assert readiness.context_evidence(context,NOW)['verified']
        stocks['3000']['資料日期']='2026-11-30'
        assert readiness.context_evidence(context,NOW)['tpex_count']==34
        context['market_margin']['TPEx融資券資料日期']='2026-11-30'
        assert not readiness.context_evidence(context,NOW)['verified']

def test_missing_partition_add_only_and_cooldown(tmp_path):
    a=fixture.archive(missing=fixture.DAYS[5]);a.markets={'TWSE':{},'TPEX':{}}
    q=[dict(market='TWSE',day=fixture.DAYS[5],code='2330')]
    with patch.object(tracking,'load_archive',return_value=a),patch.object(gap.ar,'_get',return_value={}) as get,patch.object(gap.ar,'parse_daily',return_value={'rows':[1]}),patch.object(gap.ar,'save_day',return_value=True) as save,patch.object(gap.ar,'quote_rows',return_value={'2330':{}}):
        first=gap.recover(q,tmp_path,apply=True,durable=True,http=object(),now=fixture.NOW,pause=0)
        second=gap.recover(q,tmp_path,apply=True,durable=True,http=object(),now=fixture.NOW+timedelta(minutes=5),pause=0)
    assert first['targets'][0]['status']=='TARGET_QUOTES_VERIFIED' and second['targets'][0]['status']=='COOLDOWN' and get.call_count==save.call_count==1
    ledger=(tmp_path/'data/h190/h258r7_gap_attempts.json').read_text()
    assert '2330' not in ledger and 'verified' in ledger

def test_day_queue_fair_and_rate_limit(tmp_path):
    a=fixture.archive(missing=fixture.DAYS[5]);a.markets={'TWSE':{},'TPEX':{}}
    q=[dict(market='TWSE',day=fixture.DAYS[5],code='2330'),dict(market='TPEX',day=fixture.DAYS[5],code='3293')]
    with patch.object(tracking,'load_archive',return_value=a),patch.object(gap.ar,'_get',side_effect=RuntimeError('HTTP 429')) as get:
        first=gap.recover(q,tmp_path,apply=True,durable=True,http=object(),now=fixture.NOW,pause=0)
        assert first['requests']==1 and get.call_count==1
        second=gap.recover(q,tmp_path,apply=True,durable=True,http=object(),now=fixture.NOW+timedelta(hours=1),pause=0)
    assert second['requests']==1 and get.call_count==2

def test_no_remote_authority_no_recovery(tmp_path):
    with patch('tools.h250_acceptance.Snapshot') as mock:
        mock.return_value.read.return_value={'revision':1}
        with patch('godpick_h127_sharded_records.load_snapshot',return_value=(None,'invalid hash')):
            with pytest.raises(ValueError,match='authority not verified'):gap.authority_items(tmp_path,'FETCH_HEAD')

def test_workflow_reuses_public_archive_only():
    text=(Path(__file__).resolve().parents[1]/'.github/workflows/h190_market_archive.yml').read_text()
    assert 'git fetch --no-tags origin refs/heads/runtime-data' in text and '--runtime-ref FETCH_HEAD --apply-local --budget 8' in text and 'git push origin HEAD:runtime-data' not in text

def test_real_sealed_additive_tpex_archive(tmp_path):
    from test_h190_market_archive import raw
    day=fixture.DAYS[5]; a=fixture.archive(missing=day); a.markets={'TWSE':{},'TPEX':{day:1}}
    p=tmp_path/'data/h190'; original=raw(day,'TPEX'); first=gap.ar.parse_daily(original,'TPEX',day,observed_at=fixture.NOW.isoformat())
    gap.ar.save_day(p,first); base=p/'daily/TPEX'/f'{day}.json.gz'; before=base.read_bytes()
    fresh=raw(day,'TPEX',n=gap.ar.MIN_ROWS['TPEX']+1); code=fresh['tables'][0]['data'][-1][0]
    with patch.object(tracking,'load_archive',return_value=a),patch.object(gap.ar,'_get',return_value=fresh):
        result=gap.recover([dict(market='TPEX',day=day,code=code)],tmp_path,apply=True,durable=True,http=object(),now=fixture.NOW+timedelta(hours=1),pause=0)
    assert result['targets'][0]['verified_codes']==[code]
    assert base.read_bytes()==before
    assert code in gap.ar.quote_rows(p,'TPEX',day,fixture.NOW+timedelta(hours=1))

def test_verified_git_snapshot_to_gap_queue(tmp_path):
    import subprocess
    from godpick_h127_sharded_records import write_snapshot
    from godpick_h246_seal_consistency import digest
    from godpick_h250r10_recovery import GAP_FIELDS,VERSION
    rows=[dict(fixture.row(),**{GAP_FIELDS[0]:json.dumps({'version':VERSION,'missing':[dict(market='TPEX',day='2026-07-01',code='3293',reason='STOCK_QUOTE_MISSING')]})})]
    data={}; head={'revision':1,'count':1,'payload_hash':digest(rows)}
    state,msg=write_snapshot(rows,head,get_json=lambda p,d:(data.get(p,d),'404'),put_json=lambda p,d:(data.update({p:d}) or True,'saved'),json_safe=lambda x:x,record_hash_func=digest)
    assert state,msg
    data['godpick_records_sync_state.json']=dict(head,**state)
    for p,d in data.items():
        f=tmp_path/p;f.parent.mkdir(parents=True,exist_ok=True);f.write_text(json.dumps(d),'utf-8')
    def git(*args):return subprocess.run(['git','-C',str(tmp_path),*args],check=True,capture_output=True)
    git('init');git('add','.');git('-c','user.name=Test','-c','user.email=test@example.invalid','commit','-m','synthetic snapshot')
    assert gap.authority_items(tmp_path,'HEAD')==[dict(market='TPEX',day='2026-07-01',code='3293',reason='STOCK_QUOTE_MISSING')]
