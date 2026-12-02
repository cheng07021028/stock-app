"""R22 regressions for observed production states; no live API or repository writes."""
from datetime import datetime,timedelta
from pathlib import Path
from unittest.mock import patch
import json,subprocess
import pytest
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as rec
import godpick_h258r22_reference_audit as audit
from tools import h250r10_gap_repair as gap,h258r22_publish_archive as pub
import test_h250r7_tracking as t
import test_h250r8_tracking as v8
from godpick_h250r2_nday import Calendar,TZ

CFG={'h258r17_full_scan':True,'h258r22_reprobe':True,'adjusted_max_symbols':768}

def legacy_attempt(row,a,status='OFFICIAL_RAW_MISMATCH',revision=None):
    d={'version':rec.VERSION,'identity':r.identity(row,a.cal.now),'day':a.latest,'at':(a.cal.now-timedelta(minutes=5)).isoformat(),'status':status}
    if revision:d['probe_revision']=revision
    row[rec.ATTEMPT]=r.compact(d)
    return row

def test_89_old_attempts_34_symbols_are_reprobed_once():
    a=t.archive();rows=[];calls=[]
    for i in range(89):
        c=str(3000+i%34);a.bars['TWSE',c]=a.bars['TWSE','2330'];a.quotes['TWSE',c]=a.quotes['TWSE','2330']
        rows.append(legacy_attempt(t.row(str(i),股票代號=c),a))
    def bad(m,c,*args):
        calls.append(c);return v8.provider(raw_end=118,symbol=c+'.TW')
    p,s,_=rec.plan(rows,a,r.TASKS[0],5000,CFG,bad)
    assert s['ADJUSTED_LEGACY_REPROBED']==89 and s['ADJUSTED_SYMBOLS_ATTEMPTED']==34 and len(calls)==34
    assert s['ADJUSTED_PENDING']==89 and not any(r.ADJ_PROOF in x for x in p.values())
    rows=[dict(x,**p[x['record_id']]) for x in rows]
    assert all(json.loads(x[rec.ATTEMPT])['probe_revision']=='R22' for x in rows)
    assert all(json.loads(x[rec.GAP_FIELDS[0]])['raw_endpoint_review']['end']['provider_raw']==118 for x in rows)
    _,s,_=rec.plan(rows,a,r.TASKS[0],5000,CFG,bad)
    assert s['ADJUSTED_COOLDOWN']==89 and s['ADJUSTED_SYMBOLS_ATTEMPTED']==0 and len(calls)==34

def test_migration_not_for_new_attempt_or_rate_limit():
    a=t.archive();rows=[legacy_attempt(t.row('a'),a,'HTTP_429'),legacy_attempt(t.row('b'),a,revision='R22')]
    _,s,_=rec.plan(rows,a,r.TASKS[0],5000,CFG,lambda *_:pytest.fail('cooldown bypass'))
    assert s['ADJUSTED_COOLDOWN']==2 and s['ADJUSTED_SYMBOLS_ATTEMPTED']==0

def test_second_host_only_accepts_official_exact_match():
    a=t.archive();row=legacy_attempt(t.row(),a);calls=[]
    def good(*_):calls.append(1);return v8.provider()
    p,s,_=rec.plan([row],a,r.TASKS[0],5000,CFG,lambda *_:v8.provider(raw_end=118),fallback_fetch=good)
    assert s['ADJUSTED_ALTERNATE_QUERIES']==1 and s['ADJUSTED_ALTERNATE_VERIFIED']==1 and s['ADJUSTED_PENDING']==0 and len(calls)==1
    assert r.adjusted_proof_valid(dict(row,**p['A']),a,r.identity(row,a.cal.now))
    p,s,_=rec.plan([row],a,r.TASKS[0],5000,CFG,lambda *_:v8.provider(raw_end=118),fallback_fetch=lambda *_:v8.provider(raw_end=117))
    assert s['ADJUSTED_PENDING']==1 and r.ADJ_PROOF not in p['A']
    d=json.loads(p['A'][rec.GAP_FIELDS[0]])
    assert d['raw_endpoint_review']['end']['provider_raw']==118 and d['alternate_endpoint_review']['end']['provider_raw']==117

def test_no_second_host_if_primary_valid_or_rate_limited():
    a=t.archive();row=t.row()
    def unexpected(*_):pytest.fail('secondary request')
    _,s,_=rec.plan([row],a,r.TASKS[0],5000,CFG,lambda *_:v8.provider(),fallback_fetch=unexpected)
    assert s['ADJUSTED_PENDING']==0
    def fail(*_):raise ValueError('HTTP_429')
    _,s,_=rec.plan([row],a,r.TASKS[0],5000,CFG,fail,fallback_fetch=unexpected)
    assert s['ADJUSTED_RATE_LIMITED']==1 and s['ADJUSTED_PENDING']==1

def test_daily_prior_survives_clean_runner_and_new_codes_not_starved(tmp_path):
    a=t.archive(missing=t.DAYS[5]);d=t.DAYS[5];a.markets={'TWSE':{x:1 for x in t.DAYS},'TPEX':{}}
    items=[dict(market='TWSE',day=d,code=c) for c in ('2330','2331')]
    prior={('TWSE',d,'2330'):{'daily_status':'NO_TARGET_QUOTES_CONFIRMED','daily_observed_at':a.cal.now.isoformat()}}
    with patch.object(gap.ar,'_get',return_value={}) as get,patch.object(gap.ar,'save_supplement',return_value=0),patch.object(gap.ar,'quote_rows',return_value={}):
        out=gap.recover(items,tmp_path,apply=True,durable=True,archive=a,prior_reviews=prior,http=object(),now=a.cal.now,pause=0)
    assert get.call_count==1 and out['targets'][0]['codes']==['2331'] and out['targets'][0]['cooled_codes']==['2330']
    assert out['targets'][0]['observed_at']==a.cal.now.isoformat()
    prior[('TWSE',d,'2331')]=dict(prior[('TWSE',d,'2330')])
    with patch.object(gap.ar,'_get',side_effect=AssertionError('repeat')):
        out=gap.recover(items,tmp_path/'another_runner',apply=True,durable=True,archive=a,prior_reviews=prior,http=object(),now=a.cal.now,pause=0)
    assert out['requests']==0 and out['targets'][0]['status']=='COOLDOWN' and 'observed_at' not in out['targets'][0]

def stale_fixture(n=13):
    a=t.archive();a.markets={m:{d:1 for d in t.DAYS} for m in ('TWSE','TPEX')};rows=[]
    for i in range(n):
        c=str(3000+i);a.bars['TWSE',c]=a.bars['TWSE','2330'];a.quotes['TWSE',c]=a.quotes['TWSE','2330']
        rows.append(t.row(str(i),股票代號=c,推薦日期='2026-11-07',推薦價格=101))
    return rows,a

def test_stale_cohort_13_matches_one_day_no_identity_or_price_write():
    rows,a=stale_fixture();c=audit.cohorts(rows,a)
    assert len(c)==13 and all(x['matched_quote_day']==t.DAYS[1] for x in c.values())
    for kind in r.TASKS:
        p,s,_=rec.plan(rows,a,kind,5000,CFG,lambda *_:pytest.fail('no provider on invalid anchor'))
        assert s['QUOTE_PENDING']==13 and s['STALE_REFERENCE_COHORT']==13
        assert not any(set(x)&{'推薦日期','推薦價格',r.ADJ_PROOF,r.RAW_PROOF,r.NPROOF,r.HIT_PROOF} for x in p.values())
        rows=[dict(x,**p[x['record_id']]) for x in rows]
    assert all(audit.excluded_from_learning(x) for x in rows)
    assert not audit.excluded_from_learning(dict(rows[0],推薦價格=105))
    assert not audit.excluded_from_learning(dict(rows[0],record_id='different'))
    import godpick_h82_adaptive_learning as h82,godpick_h89_selection_execution_core as h89
    import godpick_performance_feedback as pf,godpick_learning_system as ls
    assert h82.build_learning_state(rows)['data_quality']['excluded_stale_reference']==13
    assert h89.build_learning_state(rows)['excluded_stale_reference']==13
    assert pf.build_godpick_performance_profile(rows)['data_quality']['excluded_stale_reference']==13
    assert ls.build_experience_profile(rows)['excluded_stale_reference']==13

def test_small_or_ambiguous_stale_cohort_not_inferred():
    rows,a=stale_fixture(4);assert audit.cohorts(rows,a)=={}
    rows,a=stale_fixture();a.quotes['TWSE','3000']=dict(a.quotes['TWSE','3000'],**{t.DAYS[1]:999})
    assert audit.cohorts(rows,a)=={}

def test_real_archive_replay_13_july_reference_prices():
    # Public official historical quotes from baseline, not private remote records.
    root=Path(__file__).resolve().parents[1]/'data/h190'
    now=datetime(2026,11,27,23,tzinfo=TZ)
    # A compact public-price fixture derived from the actual two verified sessions.
    codes={'2330':2465,'2332':21.9,'2395':546,'2609':52.3,'3005':107.5,'3022':94.3,'3034':544,'3088':147.5,'3605':90.8,'3617':238,'4763':48.9,'6414':404,'6505':59.4}
    days=['2026-07-08','2026-07-24'];index={}
    for m in pub.ar.URLS:
        for day in days:
            for c,(row,_) in pub.ar.quote_rows(root,m,day,now).items():
                if c in codes:index.setdefault((m,c),[]).append((day,*row[1:]))
    cal=Calendar({'2026-07':set(days)},{'2026-07':now},now)
    a=r.Archive(cal,index,{m:{d:1 for d in days} for m in pub.ar.URLS})
    rows=[t.row(c,股票代號=c,市場別='上櫃' if c=='3088' else '上市',推薦日期='2026-07-25',推薦價格=v) for c,v in codes.items()]
    # Calendar latest after a closed publication must exist to make it mature.
    a.cal.days.append('2026-07-27');a.cal.dayset.add('2026-07-27');a.latest='2026-07-27'
    found=audit.cohorts(rows,a);assert len(found)==13 and {x['matched_quote_day'] for x in found.values()}=={'2026-07-08'}

def test_public_archive_publisher_allowlist_and_immutable_conflict(tmp_path,monkeypatch):
    ar=pub.ar;now=t.NOW;monkeypatch.setitem(ar.MIN_ROWS,'TWSE',1)
    src=tmp_path/'source';dst=tmp_path/'target';cal=ar._seal({'version':ar.VERSION,'month':'2026-11','observed_at':now.isoformat(),'source_url':ar.CAL_URL,'days':[t.DAYS[0],t.DAYS[1]]})
    rel='data/h190/calendar/2026-11.json';ar._write(src/rel,cal)
    day=t.DAYS[0];quote='data/h190/daily/TWSE/'+day+'.json.gz'
    payload=ar._seal({'version':ar.VERSION,'market':'TWSE','day':day,'observed_at':now.isoformat(),'source_url':ar.URLS['TWSE'],'basis':'RAW_UNADJUSTED_FIRST_OBSERVED_BACKFILL','row_count':1,'rows':[['2330',100,101,99,100,100,10000,1]]})
    ar._write(src/quote,payload)
    assert set(pub.copy_public(src,dst,[rel,quote],now))=={rel,quote}
    assert pub.copy_public(src,dst,[rel,quote],now)==[]
    assert not pub.ALLOW.fullmatch('data/h190/h258r7_gap_attempts.json') and not pub.ALLOW.fullmatch('godpick_records.json')
    payload=ar._seal({**ar._verify(payload),'rows':[['2330',101,102,100,101,100,10100,1]]});ar._write(src/quote,payload)
    with pytest.raises(ValueError,match='immutable'):pub.copy_public(src,dst,[quote],now)
    assert ar._read(dst/quote)['rows'][0][4]==100

def test_publication_actual_local_git_push_no_runtime_file(tmp_path,monkeypatch):
    ar=pub.ar;now=t.NOW;monkeypatch.setitem(ar.MIN_ROWS,'TWSE',1)
    remote=tmp_path/'remote.git';root=tmp_path/'repo';root.mkdir()
    def git(*args):return subprocess.check_output(['git','-C',str(root),*args],stderr=subprocess.STDOUT)
    subprocess.check_call(['git','init','--bare',str(remote)],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    git('init','-b','main');git('config','user.email','test@example.org');git('config','user.name','Test');git('remote','add','origin',str(remote))
    rel='data/h190/calendar/2026-11.json';ar._write(root/rel,ar._seal({'version':ar.VERSION,'month':'2026-11','observed_at':now.isoformat(),'source_url':ar.CAL_URL,'days':[t.DAYS[0]]}))
    git('add','--',rel);git('commit','-m','base');git('push','origin','main')
    quote='data/h190/daily/TWSE/'+t.DAYS[0]+'.json.gz';ar._write(root/quote,ar._seal({'version':ar.VERSION,'market':'TWSE','day':t.DAYS[0],'observed_at':now.isoformat(),'source_url':ar.URLS['TWSE'],'basis':'RAW_UNADJUSTED_FIRST_OBSERVED_BACKFILL','row_count':1,'rows':[['2330',100,101,99,100,100,10000,1]]}))
    (root/'godpick_records.json').write_text('private mock')
    class Clock:
        @staticmethod
        def now(_):return now
    monkeypatch.setattr(pub,'datetime',Clock)
    result=pub.publish(root);assert result=={'status':'PUBLIC_ARCHIVE_CONFIRMED','published':1}
    paths=git('ls-tree','-r','--name-only','origin/main').decode().splitlines();assert quote in paths and 'godpick_records.json' not in paths
    assert (root/'godpick_records.json').read_text()=='private mock'
