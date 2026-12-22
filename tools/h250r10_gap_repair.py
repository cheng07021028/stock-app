# -*- coding: utf-8 -*-
"""R10 targeted H190/H212 official additive quote recovery. Dry-run default.
Manual CSV or verified pinned runtime snapshot; never writes recommendation
records or publishes directly. Existing archive files are immutable. The H190
workflow publishes only public archive data and aggregate recovery counters.
"""
from pathlib import Path
from datetime import datetime, timedelta
from collections import defaultdict
import argparse,csv,json,re,sys,time,os,tempfile
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
import godpick_h190_market_archive as ar
from godpick_h258r34_retry import next_due


def routing_plan(items,a):
    from godpick_h258r19_market_scope import scope_review
    out=defaultdict(set);reviews={}
    for x in items:
        m,d,c=(str(x.get(k,'')).strip() for k in ('market','day','code'))
        if m not in ar.URLS or not re.fullmatch(r'\d{4,6}',c) or d not in a.cal.dayset:continue
        if d in a.bars.get((m,c),{}):continue
        scope=scope_review(m,c,d,a)
        if scope and scope.get('target_market'):
            # Only the documented same-code transfer is routed to another market.
            m=scope['target_market']
        elif scope:
            reviews[m,d,c]=dict(market=m,day=d,code=c,**scope)
            continue
        if d in a.bars.get((m,c),{}):continue
        out[m,d].add(c)
    return sorted(((m,d,sorted(cs)) for (m,d),cs in out.items()),key=lambda x:(-len(x[2]),x[0],x[1])),list(reviews.values())


def targets(items,a):
    return routing_plan(items,a)[0]


def source_error(exc):
    # No raw response/URL/token in diagnostics.
    msg=str(exc)
    if re.fullmatch(r'HTTP [1-5][0-9]{2}',msg):return msg.replace(' ','_')
    if isinstance(exc,ValueError):
        if 'conflict' in msg or 'immutable' in msg:return 'ARCHIVE_CONFLICT'
        if 'monthly fields' in msg:return 'MONTHLY_FIELDS_UNPROVEN'
        if 'identity not proven' in msg:return 'MONTHLY_IDENTITY_UNPROVEN'
        if 'unit not explicit' in msg:return 'MONTHLY_UNIT_UNPROVEN'
        if 'empty monthly' in msg:return 'MONTHLY_EMPTY_UNPROVEN'
        if 'future or intraday' in msg:return 'MONTHLY_SESSION_UNPROVEN'
        if 'date' in msg:return 'DATE_UNPROVEN'
        if 'coverage' in msg:return 'COVERAGE_INSUFFICIENT'
        return 'REPORT_VALIDATION_FAILED'
    return 'SOURCE_UNAVAILABLE'


def monthly_field_signature(raw):
    """Small public schema-only diagnostic; never retain row values or response text."""
    if not isinstance(raw,dict):return []
    tables=raw.get('tables') or [raw]
    if not isinstance(tables,list):return []
    out=[]
    for table in tables[:4]:
        if not isinstance(table,dict):continue
        fields=table.get('fields',table.get('headers',[]))
        if not isinstance(fields,list):continue
        out.append([x if re.fullmatch(r'[\u3400-\u9fff0-9()（）/% .,_-]{1,40}',x) else '[UNRECOGNIZED_LABEL]' for x in (ar._field(f) for f in fields[:40])])
    return out


def monthly_review(items,a,*,http=None,budget=8,max_seconds=75,now=None,prior_reviews=None,manual=False):
    """Target only missing endpoints, using existing H213 official monthly parser.
    Monthly rows are diagnostic evidence only, NEVER injected into H190 or used
    to fill a return. A zero-volume report is not proof of delisting/suspension.
    """
    from godpick_h213_quality_gate import monthly,URLS
    if not 0<=budget<=12:raise ValueError('monthly budget outside 0..12')
    if http is None:
        import requests
        http=requests.Session()
    now=now or datetime.now(ar.TZ);queue=defaultdict(set)
    for m,d,codes in targets(items,a):
        for c in codes:
            if re.fullmatch(r'[1-9]\d{3}',c):queue[m,c,d[:7]].add(d)
    # Prior per-date diagnostics are stored by the existing exact-ID H241 CAS.
    # Rotate month groups rather than re-querying the largest eight forever.
    prior_reviews=prior_reviews or {}; ready=[]; cooled=0; retry_times=[]
    for (m,c,month),days in queue.items():
        stamps=[];due=False
        for d in days:
            old=prior_reviews.get((m,d,c),{})
            try:
                stamp=datetime.fromisoformat(old.get('monthly_observed_at',''))
                if stamp.tzinfo is None or stamp>now:raise ValueError('invalid review time')
                stamps.append(stamp.isoformat())
                end=next_due('monthly',old.get('monthly_status'),stamp,now,manual=manual)
                if old.get('monthly_status')=='OFFICIAL_ZERO_VOLUME' and not old.get('monthly_activity'):
                    end=min(end,stamp+timedelta(hours=1)) if end else None
                if end is None or now>=end:due=True
                else:retry_times.append(end)
            except (TypeError,ValueError):due=True
        if due:ready.append((min(stamps) if len(stamps)==len(days) else '',m,c,month,days))
        else:cooled+=1
    out=[];count=0;deadline=time.monotonic()+max_seconds;limited=set()
    for _,m,c,month,days in sorted(ready,key=lambda x:(x[0],-len(x[4]),x[1:4])):
        if count>=budget or time.monotonic()>=deadline or m in limited:continue
        count+=1;raw=None
        try:
            params={'date':month.replace('-','')+'01','stockNo':c,'response':'json'} if m=='TWSE' else {'date':month.replace('-','/')+'/01','code':c,'id':'','response':'json'}
            raw=ar._get(http,URLS[m],params,12)
            audit={}
            _,states=monthly(raw,m,c,month,now,audit=audit)
            for d in sorted(days):
                status=states.get(d,'NOT_LISTED_IN_REPORT')
                if status=='POSITIVE_QUOTE':status='MONTHLY_POSITIVE_SCOPE_REVIEW'
                out.append(dict(market=m,day=d,code=c,monthly_status=status,monthly_observed_at=now.isoformat(),
                    **({'monthly_activity':audit[d],'monthly_report_sha256':ar._seal(raw)['sha256']} if d in audit else {})))
        except Exception as exc:
            code=source_error(exc)
            if code=='HTTP_429':limited.add(m)
            out.extend(dict(market=m,day=d,code=c,monthly_status=code,monthly_observed_at=now.isoformat(),**({'monthly_field_signature':monthly_field_signature(raw)} if code=='MONTHLY_FIELDS_UNPROVEN' else {})) for d in sorted(days))
    return {'requests':count,'reviews':out,'remaining_groups':len(queue)-count,'cooldown_groups':cooled,'target_groups':len(queue),'eligible_groups':len(ready),'next_retry_epoch':int(min(retry_times).timestamp()) if retry_times else 0}


def recover(items,root=ROOT,*,apply=False,budget=8,http=None,now=None,pause=1.2, durable=False, archive=None, max_seconds=None, prior_reviews=None,manual=False):
    from godpick_h250r7_tracking import load_archive
    if not 1<=budget<=12:raise ValueError('budget outside 1..12')
    root=Path(root);p=root/'data/h190';a=archive if archive is not None else load_archive(root,now);queue,scope_reviews=routing_plan(items,a);result=[];count=0
    live=now is None
    deadline=time.monotonic()+max_seconds if max_seconds is not None else None
    now=now or datetime.now(ar.TZ)
    ledger=p/'h258r7_gap_attempts.json'
    attempts={}
    if durable and ledger.exists():
        doc=json.loads(ledger.read_text('utf-8'))
        if doc.get('version')!='H258R7_DAY_QUEUE' or not isinstance(doc.get('attempts'),dict):raise ValueError('invalid gap ledger')
        attempts=doc['attempts']
    def last(m,d):
        return attempts.get(m+'|'+d,{})
    if durable:
        # Remote per-target history survives reboot; the local date ledger may not.
        # An unattempted target must precede repeatedly queried groups.
        def order(x):
            m,d,codes=x
            stamps=[(prior_reviews or {}).get((m,d,c),{}).get('daily_observed_at','') or '' for c in codes]
            return (min(stamps) if prior_reviews is not None and stamps else last(m,d).get('at',''),-len(codes),m,d)
        queue.sort(key=order)
    rate_limited=False
    prior_reviews=prior_reviews if isinstance(prior_reviews,dict) else None
    if apply and http is None:
        import requests
        http=requests.Session()
    for m,d,codes in queue:
        row={'market':m,'day':d,'codes':codes,'status':'QUEUED'};result.append(row)
        missing_partition=d not in a.markets.get(m,{})
        if missing_partition and not durable:row['status']='H190_PARTITION_MISSING';continue
        # R12 permits verified additive receipts after the original immutable supplement.
        # The existing ledger still rate-limits repeated date requests.
        if not apply:continue
        if durable and prior_reviews is not None:
            due=[];cooled=[]
            for c in codes:
                prior=prior_reviews.get((m,d,c),{})
                try:
                    stamp=datetime.fromisoformat(prior.get('daily_observed_at',''))
                    status=prior.get('daily_status','')
                    if stamp.tzinfo is None or stamp>now:raise ValueError('invalid review time')
                    # Positive additions are immutable. A genuinely missing
                    # target is not repeatedly requested every new runner.
                    end=next_due('daily',status,stamp,now,manual=manual)
                    if status=='NO_TARGET_QUOTES_CONFIRMED' and prior.get('monthly_status')=='OFFICIAL_ZERO_VOLUME' and not prior.get('daily_activity'):
                        end=min(end,stamp+timedelta(hours=1)) if end else None
                    if end is not None and now<end:
                        cooled.append(c)
                        row['next_retry_epoch']=min(row.get('next_retry_epoch',int(end.timestamp())),int(end.timestamp()))
                        continue
                except (ValueError,TypeError):pass
                due.append(c)
            if cooled:row['cooled_codes']=cooled
            if not due:row['status']='COOLDOWN';continue
            codes=due;row['codes']=codes
        if durable and prior_reviews is None:
            prev=last(m,d)
            if prev:
                stamp=datetime.fromisoformat(prev['at'])
                if stamp.tzinfo is None or stamp>now:raise ValueError('invalid gap attempt time')
                if now-stamp<timedelta(hours=24 if prev.get('status')!='NO_TARGET_QUOTES_CONFIRMED' else 168):
                    row['status']='COOLDOWN';continue
        if count>=budget or rate_limited or (deadline is not None and time.monotonic()>=deadline):row['status']='BUDGET_DEFERRED';continue
        count+=1
        row['observed_at']=now.isoformat()
        try:
            params={'date':d.replace('-',''),'type':'ALLBUT0999','response':'json'} if m=='TWSE' else {'date':d.replace('-','/'),'type':'EW','response':'json'}
            raw=ar._get(http,ar.URLS[m],params,12)
            obs=(datetime.now(ar.TZ) if live else now).isoformat()
            if missing_partition:
                parsed=ar.parse_daily(raw,m,d,observed_at=obs)
                n=len(parsed['rows']) if ar.save_day(p,parsed) else 0
            else:n=ar.save_supplement(p,m,d,raw,obs)
            verified=ar.quote_rows(p,m,d,datetime.fromisoformat(obs))
            found=[c for c in codes if c in verified]
            row.update(status='TARGET_QUOTES_VERIFIED' if found else 'NO_TARGET_QUOTES_CONFIRMED',added=n,verified_codes=found,remaining_codes=[c for c in codes if c not in verified],observed_at=obs)
            # Reuse the validated daily parser. Absence is not zero activity.
            if row['remaining_codes']:
                try:
                    from godpick_h212_data_recovery import daily_gap_audit
                    row['daily_gap_audit']=daily_gap_audit(raw,m,d,obs,row['remaining_codes'])
                except Exception:pass
        except Exception as exc:
            row.update(status='SOURCE_OR_ARCHIVE_CONFLICT',error_type=type(exc).__name__,source_reason=source_error(exc))
            if str(exc)=='HTTP 429':rate_limited=True
        if durable:
            attempts[m+'|'+d]={'at':now.isoformat(),'status':row['status'],'requested':len(codes),'verified':len(row.get('verified_codes',[]))}
            ledger.parent.mkdir(parents=True,exist_ok=True)
            # Only aggregate market/day counters; never publish private stock or record IDs.
            fd,tmp=tempfile.mkstemp(dir=ledger.parent,prefix='.gap-')
            try:
                with os.fdopen(fd,'w',encoding='utf-8') as f:json.dump({'version':'H258R7_DAY_QUEUE','attempts':attempts},f,sort_keys=True)
                os.replace(tmp,ledger)
            finally:
                if os.path.exists(tmp):os.unlink(tmp)
        if pause:time.sleep(pause)
    return {'mode':'LOCAL_ADD_ONLY' if apply else 'DRY_RUN','requests':count,'targets':result,'scope_reviews':scope_reviews,'remote_publication':False,'recommendation_data_changed':False}


def authority_items(root,ref):
    from tools.h250_acceptance import Snapshot
    from godpick_h246_seal_consistency import digest
    from godpick_h127_sharded_records import load_snapshot
    from godpick_h250r10_recovery import queue_from_rows
    s=Snapshot(root,ref)
    head=s.read('godpick_records_sync_state.json')
    if not isinstance(head,dict) or type(head.get('revision')) is not int or head['revision']<=0:raise ValueError('invalid authority revision')
    rows,_=load_snapshot(head,get_json=lambda path,default:(s.read(path) if path in s.paths else default,'pinned runtime snapshot'),record_hash_func=digest)
    if not isinstance(rows,list):raise ValueError('remote authority not verified; no recovery')
    return [dict(market=m,day=d,code=c,reason=reason) for m,d,c,reason in queue_from_rows(rows)]


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    group=p.add_mutually_exclusive_group(required=True)
    group.add_argument('--queue',type=Path);group.add_argument('--runtime-ref')
    p.add_argument('--root',type=Path,default=ROOT);p.add_argument('--budget',type=int,default=8);p.add_argument('--apply-local',action='store_true');a=p.parse_args(argv)
    if a.runtime_ref:
        items=authority_items(a.root,a.runtime_ref)
    else:
        with a.queue.open(encoding='utf-8-sig',newline='') as f:items=list(csv.DictReader(f))
    report=recover(items,a.root,apply=a.apply_local,budget=a.budget,durable=bool(a.runtime_ref))
    if a.runtime_ref:
        from collections import Counter
        print(json.dumps({'requests':report['requests'],'status_counts':dict(Counter(x['status'] for x in report['targets'])),'verified_quotes':sum(len(x.get('verified_codes',[])) for x in report['targets'])},ensure_ascii=False))
    else:print(json.dumps(report,ensure_ascii=False,indent=2))
    return 0

if __name__=='__main__':raise SystemExit(main())
