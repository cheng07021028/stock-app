"""R12 bounded repair: no remote credentials, no real user record writes."""
from datetime import datetime, timedelta
from unittest.mock import patch
import json
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as rec
import godpick_h117_official_market_closure as official
from godpick_h138_unattended_bridge import verified_eod_with_recovery
from godpick_h134_decision_vault import archive_once
import test_h250r7_tracking as t
import test_h250r8_tracking as v8
import test_h138_unattended as h138


def next_archive():
    a=t.archive(); day='2026-11-30'
    now=datetime(2026,11,30,20,tzinfo=r.TZ)
    from godpick_h250r2_nday import Calendar
    cal=Calendar({'2026-11':set(t.DAYS+[day])},{'2026-11':now},now)
    return r.Archive(cal,{('TWSE','2330'):[*a.bars[('TWSE','2330')].values(),(day,120,123,118,120)]},{})


def test_old_proof_remains_historical_not_current_and_new_day_retry():
    a=t.archive(); row=t.row(); ident=r.identity(row,a.cal.now)
    delta,_=r.adjusted_delta(row,a,ident,v8.provider());row.update(delta)
    b=next_archive(); stamp=b.cal.now-timedelta(minutes=5)
    row[rec.ATTEMPT]=r.compact({'version':rec.VERSION,'identity':ident,'day':a.latest,'at':stamp.isoformat(),'status':'ADJUSTED_CORROBORATED'})
    assert not r.adjusted_proof_valid(row,b,ident)
    assert r.adjusted_proof_valid(row,b,ident,asof=a.latest)
    def provider(*args):
        out=v8.provider();out['bars'][b.latest]=(120,120);return out
    p,s,g=rec.plan([row],b,r.TASKS[0],10,{},provider)
    assert s['ADJUSTED_HISTORICAL_VERIFIED']==1 and s['ADJUSTED_CORROBORATED']==1
    assert r.adjusted_proof_valid(dict(row,**p['A']),b,ident)


def test_failed_cooldown_not_bypassed_at_new_day():
    b=next_archive();row=t.row();ident=r.identity(row,b.cal.now)
    row[rec.ATTEMPT]=r.compact({'version':rec.VERSION,'identity':ident,'day':t.DAYS[-1],'at':(b.cal.now-timedelta(minutes=5)).isoformat(),'status':'HTTP_429'})
    def denied(*args):raise AssertionError('must not call provider')
    p,s,g=rec.plan([row],b,r.TASKS[0],10,{},denied)
    assert s['ADJUSTED_COOLDOWN']==1 and s['ADJUSTED_SYMBOLS_ATTEMPTED']==0


def test_old_proof_tamper_or_future_date_rejected():
    a=t.archive();row=t.row();ident=r.identity(row,a.cal.now)
    delta,_=r.adjusted_delta(row,a,ident,v8.provider());row.update(delta)
    row[r.ADJ_VALUE]=999
    assert not r.adjusted_proof_valid(row,next_archive(),ident,asof=a.latest)
    assert not r.adjusted_proof_valid(row,a,ident,asof='2026-12-01')
    assert not r.adjusted_proof_valid(row,a,ident,asof=[])


def fake_sources(day):
    return {'errors':{},'sources':{src:{'source':src,'source_url':url,'day':day,'rows':[{'code':str(i),'date':day,'close':100} for i in range(official.MIN_COUNTS[src])]} for src,url in official.MARKET_URLS.items()}}


def test_eod_missing_recovers_verified_same_day(tmp_path):
    now=h138.NOW;day=now.date();obs=now+timedelta(seconds=2)
    with patch.object(official,'fetch_sources',return_value=fake_sources(day.isoformat())) as fetch:
        out=verified_eod_with_recovery(tmp_path,day,now=now,clock=lambda:obs)
    assert out['status']=='EOD_THREE_MARKETS_INTERNAL_HASH_VERIFIED';fetch.assert_called_once_with(timeout=8,attempts=1)
    with patch.object(official,'fetch_sources',side_effect=AssertionError('already verified')):
        assert verified_eod_with_recovery(tmp_path,day,now=obs)['status']=='EOD_THREE_MARKETS_INTERNAL_HASH_VERIFIED'


def test_stale_sources_never_publish(tmp_path):
    now=h138.NOW
    with patch.object(official,'fetch_sources',return_value=fake_sources('2026-10-19')):
        out=verified_eod_with_recovery(tmp_path,now.date(),now=now,clock=lambda:now)
    assert out['status']=='EOD_RECOVERY_PENDING' and not list(tmp_path.rglob('*.gz'))


def test_corrupt_existing_eod_never_overwritten(tmp_path):
    now=h138.NOW;p=tmp_path/'data/h117/daily/TWSE'/f'{now.date()}.json.gz';p.parent.mkdir(parents=True);p.write_bytes(b'bad')
    with patch.object(official,'fetch_sources',side_effect=AssertionError('no recovery on corrupt file')):
        out=verified_eod_with_recovery(tmp_path,now.date(),now=now)
    assert out['status']=='EOD_READ_FAILED' and p.read_bytes()==b'bad'


def test_readback_404_retry_without_reupload():
    from test_h134_decision_vault import snapshot, CFG, FakeGitHub, Response
    class Delayed(FakeGitHub):
        count=0
        def get(self,url,**kwargs):
            if self.put_calls and self.count<2:
                self.count+=1;return Response(404)
            return super().get(url,**kwargs)
    api=Delayed()
    with patch('time.sleep'):
        out=archive_once(snapshot(),config=CFG,transport=api)
    assert out['confirmed'] and len(api.put_calls)==1 and api.count==2


def test_second_supplement_add_only_and_observation_time(tmp_path):
    from test_h212_data_recovery import seed,OBS,LATER
    from test_h190_market_archive import raw,DAY
    import godpick_h190_market_archive as ar
    p=seed(tmp_path); m='TWSE'; base=p/'daily'/m/(DAY+'.json.gz'); base_before=base.read_bytes()
    assert ar.save_supplement(p,m,DAY,raw(n=701),LATER.isoformat())==1
    first=ar.supplemental_path(p,m,DAY);before=first.read_bytes();later=LATER+timedelta(hours=1)
    assert ar.save_supplement(p,m,DAY,raw(n=702),later.isoformat())==1
    assert base.read_bytes()==base_before and first.read_bytes()==before
    assert '1701' not in ar.quote_rows(p,m,DAY,LATER)
    assert ar.quote_rows(p,m,DAY,later)['1701'][1]==later
    assert ('TWSE','1701') in ar._index(p,asof=later)[2]
    assert ar.save_supplement(p,m,DAY,raw(n=702),later.isoformat())==0
    import pytest
    conflicting=raw(n=703);conflicting['tables'][0]['data'][700][7]='100.5'
    with pytest.raises(ValueError,match='conflict'):ar.save_supplement(p,m,DAY,conflicting,later.isoformat())
    assert len(ar._supplement_chain_paths(p,m,DAY))==2
    # Corrupted parent receipt must not be accepted by the index.
    last=ar._supplement_chain_paths(p,m,DAY)[-1];v=ar._read(last);v['parent_sha256']='bad';ar._write(last,ar._seal(v))
    assert ar._index(p,asof=later)[3]


def test_targeted_recovery_does_not_skip_existing_supplement(tmp_path):
    from test_h212_data_recovery import seed,LATER
    from test_h190_market_archive import raw,DAY
    import godpick_h190_market_archive as ar
    from tools import h250r10_gap_repair as gap
    p=seed(tmp_path);m='TWSE';ar.save_supplement(p,m,DAY,raw(n=701),LATER.isoformat())
    a=t.archive();a.markets={'TWSE':{DAY:701},'TPEX':{}};a.cal.dayset.add(DAY)
    with patch.object(r,'load_archive',return_value=a),patch.object(ar,'_get',return_value=raw(n=702)):
        out=gap.recover([{'market':m,'day':DAY,'code':'1701'}],tmp_path,apply=True,durable=True,http=object(),now=LATER+timedelta(hours=1),pause=0)
    assert out['targets'][0]['status']=='TARGET_QUOTES_VERIFIED' and out['targets'][0]['verified_codes']==['1701']


def test_adjusted_budget_stops_new_waves_not_pending_proof():
    from types import SimpleNamespace
    a=t.archive();rows=[t.row(str(i),股票代號=str(3000+i)) for i in range(10)]
    for row in rows:
        code=row['股票代號'];a.bars['TWSE',code]=a.bars['TWSE','2330'];a.quotes['TWSE',code]=a.quotes['TWSE','2330']
    def provider(m,c,*args):
        p=v8.provider();p['symbol']=c+'.TW';return p
    times=iter([0,91]);clock=SimpleNamespace(monotonic=lambda:next(times))
    with patch.object(rec,'time',clock):
        p,s,g=rec.plan(rows,a,r.TASKS[0],100,{},provider)
    assert s['ADJUSTED_SYMBOLS_ATTEMPTED']==8 and s['ADJUSTED_QUERY_BUDGET_REACHED']==1
    assert s['ADJUSTED_PROVIDER_DEFERRED']==2 and s['ADJUSTED_PENDING']==2
    assert sum(rec.ATTEMPT in row for row in p.values())==8
