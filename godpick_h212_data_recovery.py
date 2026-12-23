# -*- coding: utf-8 -*-
"""H212 bounded official repair, evidence gap and descriptive outcome attribution.
Never writes trade authority, fills suspended bars, or retroactively freezes signals.
"""
from collections import Counter, defaultdict
from datetime import datetime, timedelta, time
from math import ceil
from pathlib import Path
import io, math, time as wall
import unicodedata
from datetime import date
import godpick_h190_market_archive as ar
import godpick_h191_opportunity_engine as tech
import godpick_h194_performance as perf
import godpick_h259r22_scope_governance as scope22
VERSION='V191-H212-DATA-RECOVERY'
R21='H259-R21'
ROOT=Path(__file__).resolve().parent
REL=Path('data/h212/repair.json')


def other_market_review(rosters,market,code,name,missing,now):
    """Current roster identity is not a historical membership ledger. Only
    rank missing days on/after the other market's verified listing date lower;
    do not remove the stock, shift a quote, or assert a transfer event.
    """
    other='TPEX' if market=='TWSE' else 'TWSE'
    current=rosters.get(market);opposite=rosters.get(other)
    if current is None or opposite is None or code in current:return None
    item=opposite.get(code,{})
    norm=lambda x:''.join(unicodedata.normalize('NFKC',str(x or '')).split())
    if not norm(name) or norm(name)!=norm(item.get('name')) or not item.get('isin'):return None
    day=item.get('listing_day')
    try:
        if date.fromisoformat(day).isoformat()!=day or day>perf.stamp(now).date().isoformat():return None
    except (ValueError,TypeError):return None
    ds=sorted(set(d for d in missing if d>=day))
    if not ds:return None
    return {'market':other,'listing_day':day,'isin':item['isin'],'days':ds,
            'status':'OTHER_MARKET_CURRENT_IDENTITY_REVIEW_ONLY'}


def gaps(root,now,technical=None):
    root=Path(root);now=perf.stamp(now);p=root/'data/h190';t=technical if technical is not None else tech.run(root,now=now,top=100)
    cal,markets,rows,errors=ar._index(p,asof=now);day=t['asof'];expected=sorted({d for ds in cal.values() for d in ds if d<=day})[-60:]
    u=tech.master_map(tech.read_json(root/'stock_master_cache.json',[]));diagnostics={(r['市場'],r['股票代號']):r for r in t['diagnostic']};detail=[];byday=Counter();near=Counter();two=Counter();counts=Counter();missing_days=[];targets_by_day=defaultdict(set);route_by_day=defaultdict(set)
    # R19: distinguish raw-session completeness from technical validity. A
    # complete 60-day series can still fail the raw-price/corporate-action gate.
    # Current roster is only evidence for review, never a historical universe.
    raw_counts={m:Counter() for m in ar.URLS};rosters={};roster_errors=[]
    try:
        from godpick_h214_universe import load_rosters
        rosters,roster_errors=load_rosters(root,now)
    except Exception as exc:roster_errors=[type(exc).__name__]
    for m in ar.URLS:
        missing_days.extend({'市場':m,'交易日':d} for d in expected if d not in markets[m])
    for c,r in u.items():
        m=r['市場'];d=diagnostics.get((m,c),{});reason=d.get('缺口','')
        if not d:reason='無技術診斷'
        available={x[0] for x in rows.get((m,c),[]) if x[0] in expected};absent=[d for d in expected if d not in available]
        rc=raw_counts[m];rc['universe']+=1
        if len(expected)!=60:rc['calendar_pending']+=1
        elif not absent:rc['raw_complete']+=1
        else:
            rc['raw_missing']+=1;rc['missing_stock_days']+=len(absent)
            if len(absent)==1:rc['one_day_missing']+=1
            elif len(absent)==2:rc['two_days_missing']+=1
            if not available:rc['no_rows']+=1
        if not reason and not absent:continue
        kind='行情未齊' if absent else '價格異常待權息核對' if '跳空' in reason else '其他資料條件待核'
        if len(expected)!=60:kind='交易日曆不足'
        elif absent and any(d not in markets[m] for d in absent):kind='市場整日缺口'
        elif absent and not available:kind='60日無有效行情／上市狀態待核'
        elif absent and available==set(expected[expected.index(min(available)):]):kind='期初連續缺口／上市狀態待核'
        elif absent:kind='個股缺日／無成交或來源漏列待核'
        rr=rosters.get(m);listing=(rr or {}).get(c,{}).get('listing_day');roster_status='ROSTER_UNAVAILABLE' if rr is None else 'PRESENT_CURRENT_ROSTER' if c in rr else 'ABSENT_CURRENT_ROSTER_NOT_DELIST_PROOF'
        route=other_market_review(rosters,m,c,r.get('股票名稱'),absent,now)
        route_days=set(route['days']) if route else set()
        before_listing=sum(1 for d in absent if listing and d<listing)
        if absent:
            rc['roster_absent']+=int(roster_status=='ABSENT_CURRENT_ROSTER_NOT_DELIST_PROOF');rc['pre_listing_review']+=int(bool(before_listing))
        counts[m,kind]+=1
        for d in absent:
            if d in markets[m]:
                byday[m,d]+=1;targets_by_day[m,d].add(c)
                if d in route_days:route_by_day[m,d].add(c)
                # Ranking only; even a suspected listing-date issue remains
                # visible and eligible for ordinary evidence recovery.
                if len(expected)==60 and len(absent)==1:near[m,d]+=1
                elif len(expected)==60 and len(absent)==2:two[m,d]+=1
        detail.append({**r,'資料日':day,'原診斷':reason,'缺口類型':kind,'有效日數':len(available),'缺日數':len(absent),'缺日期':'、'.join(absent),'名冊狀態':roster_status,'名冊上市日':listing,'名冊上市日前缺日數':before_listing,'r27_other_market_review':route})
    window={}
    for m,rc in raw_counts.items():
        n=rc['universe'];valid=t.get('coverage',{}).get(m,{}).get('valid');minimum=ceil(n*.95)
        window[m]={**{k:rc[k] for k in ('universe','raw_complete','raw_missing','missing_stock_days','one_day_missing','two_days_missing','no_rows','calendar_pending','roster_absent','pre_listing_review')},'minimum_95':minimum,'technical_valid':valid,'technical_gap_to_95':max(0,minimum-valid) if type(valid) is int and 0<=valid<=n else None,'raw_gap_to_95':max(0,minimum-rc['raw_complete']) if len(expected)==60 and n else None}
    queue=[{'市場':m,'交易日':d,'缺檔數':n,'補一日可完成原價視窗':near[m,d],'尚缺兩日股票':two[m,d],'缺價代號':sorted(targets_by_day[m,d]),'r27_other_market_review_codes':sorted(route_by_day[m,d])} for (m,d),n in sorted(byday.items(),key=lambda x:(-near[x[0]],-two[x[0]],-x[1],x[0]))]
    return {'expected_sessions':expected,'day':day,'coverage':t['coverage'],'calendar_days':len(expected),'market_missing':missing_days,'archive_errors':errors,'stock_gaps':detail,'gap_summary':[{'市場':m,'原因':k,'檔數':v} for (m,k),v in sorted(counts.items())],'day_queue':queue,'technical_status':t['status'],'history_window':{'version':'H259-R19','scope':'RAW_SESSION_COMPLETENESS_NOT_TECHNICAL_APPROVAL','start':expected[0] if expected else None,'end':expected[-1] if expected else None,'calendar_days':len(expected),'markets':window,'roster_errors':roster_errors}}



def daily_gap_audit(raw,market,day,observed,codes):
    """Reconcile the exact missing codes with the *same* official daily report.
    Evidence only: no replacement OHLC, no suspension inference, no universe edit.
    Re-use parse_daily so rejected reports cannot supply qualified evidence.
    """
    fresh=ar._verify(ar.parse_daily(raw,market,day,observed_at=observed))
    valid={r[0] for r in fresh['rows']};targets=set(codes);selected=[]
    for table in raw.get('tables') or [raw]:
        if not isinstance(table,dict):continue
        fields=[ar._field(x) for x in (table.get('fields') or table.get('headers') or [])]
        idx={k:next((fields.index(a) for a in aliases if a in fields),None) for k,aliases in ar.ALIASES.items()}
        if all(idx[k] is not None for k in ('code','open','high','low','close','shares','amount')):selected.append((table,idx))
    if len(selected)!=1:raise ValueError('daily evidence table ambiguous')
    table,idx=selected[0];seen={};out=[]
    for row in table.get('data',[]):
        if not isinstance(row,(list,tuple)) or len(row)<=max(i for i in idx.values() if i is not None):continue
        code=str(row[idx['code']]).strip()
        if code in targets:seen[code]=row
    for code in sorted(targets):
        row=seen.get(code);v=a=n=None
        if row is not None:
            v,a=[ar._num(row[idx[k]]) for k in ('shares','amount')]
            n=ar._num(row[idx['trades']]) if idx['trades'] is not None else None
        if code in valid:status='DAILY_VALID_QUOTE'
        elif row is None:status='DAILY_CODE_NOT_LISTED'
        else:
            prices=[ar._num(row[idx[k]]) for k in ('open','high','low','close')]
            if v==0 and (a==0 and n==0):status='DAILY_REPORT_ZERO_ACTIVITY'
            elif v==0:status='DAILY_ZERO_SHARES_SCOPE_REVIEW'
            elif any(x is None or x<=0 for x in prices):status='DAILY_OHLC_UNAVAILABLE'
            else:status='DAILY_INVALID_QUOTE_OR_UNITS'
        out.append({'code':code,'status':status,'reported_shares':v,'reported_amount':a,'reported_trades':n})
    return {'version':R21,'observed_at':observed,'market':market,'day':day,'session_scope':fresh.get('session_scope'),'report_sha256':ar._seal(raw)['sha256'],'counts':dict(Counter(r['status'] for r in out)),'rows':out,'scope':'SOURCE_REPORT_ONLY_NO_SUSPENSION_OR_AUTHORITY_CHANGE'}


def evidence_gap_summary(gap,state,monthly_state,now):
    """Count current missing stock-days only, matching dated evidence; do not promote.
    A missing month entry, a source error and an explicit dated result are distinct.
    """
    counts={m:Counter() for m in ar.URLS};daily={m:Counter() for m in ar.URLS};roster={m:Counter() for m in ar.URLS}
    observed={}
    for k,v in monthly_state.items():
        try:
            at=perf.stamp(v['at'])
            if at>now:continue
            m,c,month=k.split(':');details={d['交易日']:d for d in v.get('detail',[]) if d.get('市場')==m and d.get('股票代號')==c and d.get('交易日','')[:7]==month}
            for d,r in details.items():observed[m,c,d]=r.get('補證狀態','UNCLASSIFIED')
            if v.get('status')=='ERROR':
                for d in v.get('requested_days',[]):
                    if d[:7]==month:observed.setdefault((m,c,d),'SOURCE_ERROR')
        except (KeyError,TypeError,ValueError):continue
    day_audits={}
    for k,v in state.items():
        try:
            audit=v.get('daily_gap_audit',{});m,d=k.split(':')
            if audit.get('version')!=R21 or audit.get('market')!=m or audit.get('day')!=d or perf.stamp(audit['observed_at'])>now:continue
            day_audits[m,d]={r['code']:r['status'] for r in audit.get('rows',[])}
        except (KeyError,TypeError,ValueError):continue
    seen=set()
    for r in gap.get('stock_gaps',[]):
        m,c=r.get('市場'),r.get('股票代號')
        if m not in counts or not c:continue
        for d in r.get('缺日期','').split('、'):
            if not d or (m,c,d) in seen:continue
            seen.add((m,c,d));counts[m][observed.get((m,c,d),'NO_DATED_EVIDENCE')]+=1
            daily[m][day_audits.get((m,d),{}).get(c,'NO_DATED_DAILY_AUDIT')]+=1
            roster[m][r.get('名冊狀態','ROSTER_UNAVAILABLE')]+=1
    return {'version':R21,'scope':'CURRENT_MISSING_STOCK_DAYS_ONLY_NO_DENOMINATOR_CHANGE','markets':{m:{'missing_stock_days':sum(counts[m].values()),'monthly_status_counts':dict(counts[m]),'daily_status_counts':dict(daily[m]),'roster_status_counts':dict(roster[m])} for m in ar.URLS}}

def targeted_monthly_candidates(queue,monthly_state,now):
    """Only source-matched, dated corroboration for a currently missing code.

    This is a recheck priority, never authority to import a monthly quote.
    R22 retains the original per-day observation across subsequent errors.
    """
    from godpick_h213_quality_gate import URLS as monthly_urls
    now=perf.stamp(now);out=defaultdict(dict)
    if not isinstance(monthly_state,dict):return {}
    for key,entry in monthly_state.items():
        try:m,c,_=key.split(':')
        except (ValueError,AttributeError):continue
        for day,record in scope22.monthly_evidence(key,entry,now).items():
            row=record['detail'];target=queue.get((m,day),{})
            if c not in target.get('缺價代號',[]):continue
            if row.get('補證狀態')!='CROSS_REPORT_CANDIDATE' or row.get('來源')!=monthly_urls.get(m):continue
            overlap=row.get('一致重疊日');conflict=row.get('衝突日數')
            if type(overlap) is not int or overlap<3 or type(conflict) is not int or conflict!=0:continue
            out[m,day][c]=perf.stamp(record['at'])
    return dict(out)


def repair(root=ROOT,now=None,*,budget=8,http=None,pause=1.2,timeout=12):
    """Re-fetch dated official batches; additions only; cooldown stops futile repeats.
    Missing whole dates remain H190's responsibility; corrupt original files require manual audit.
    """
    if not 1<=budget<=12:raise ValueError('budget outside 1..12')
    if http is None:
        import requests
        http=requests.Session()
    root=Path(root);live=now is None;now=perf.stamp(now or datetime.now(ar.TZ));p=root/'data/h190';before=gaps(root,now);state={}
    try:
        old=ar._read(root/REL)
        if old.get('version')==VERSION and perf.stamp(old['asof'])<=now:state=old.get('attempts',{})
    except (OSError,ValueError,TypeError,KeyError):pass
    # Expire old attempt metadata, retain recent diagnostics. No archive deletion.
    state={k:v for k,v in state.items() if k.split(':')[-1]>= (now.date()-timedelta(days=120)).isoformat()}
    tried=[];added=0;fail=Counter();n=0
    # Round-robin market queues to avoid one market consuming the entire budget.
    qs={m:[] for m in ar.URLS}
    # R27: preserve the original observation time and stock identity. A
    # newer monthly receipt for an unrelated or already repaired stock must
    # never bypass a whole market day's cooldown.
    monthly_state={}
    try:
        h=ar._read(root/'data/h213/monthly_health.json')
        if h.get('version')=='V191-H213-QUALITY-GATE' and perf.stamp(h['asof'])<=now:
            if isinstance(h.get('attempts'),dict):monthly_state=h['attempts']
    except (OSError,ValueError,TypeError,KeyError):pass
    # R15: reserve priority inside the existing bounded queue for the latest
    # paired-session H206 coverage deficit; no new worker or extra budget.
    priority={};priority_error=None
    try:
        from godpick_h206_market_gap import build as market_build
        from godpick_h258_calendar import latest_quote_status
        pair=latest_quote_status(p,now)
        if pair.get('paired_ready') is True:
            market=market_build(root,now)
            if market.get('day')==pair.get('latest') and market.get('previous_day'):
                from godpick_h259r16_gap_triage import pair_targets
                targets=pair_targets(market)
                by_pair=defaultdict(set)
                for (m,c,_),v in targets.items():
                    for day in v['days']:by_pair[m,day].add(c)
                # Historical diagnostic-only inputs predate integer counts.
                # Never use the legacy percentage if either count is present.
                for m,v in market.get('coverage',{}).items():
                    if m not in ar.URLS or not isinstance(v,dict) or any(k in v for k in ('主檔一般股','雙日有價')):continue
                    ratio=v.get('雙日覆蓋率%')
                    if type(ratio) not in (int,float) or not 0<=ratio<95:continue
                    for day,key in ((market['day'],'當日缺價'),(market['previous_day'],'前日缺價')):
                        codes=(v.get('缺價代號') or {}).get(key,[])
                        by_pair[m,day].update(c for c in codes if isinstance(c,str) and len(c)==4 and c.isascii() and c.isdigit() and c[0]!='0')
                for (m,day),codes in by_pair.items():
                    if codes:priority[m,day]={'市場':m,'交易日':day,'缺檔數':len(codes),'priority':'H206_LATEST_PAIR','缺價代號':sorted(codes)}
    except Exception as exc:priority_error=type(exc).__name__
    queue={(x['市場'],x['交易日']):x for x in before['day_queue']}
    for key,row in priority.items():
        base=queue.get(key,{})
        codes=sorted(set(base.get('缺價代號',[]))|set(row.get('缺價代號',[])))
        queue[key]={**base,**row,'缺價代號':codes,'缺檔數':len(codes)}
    evidence=targeted_monthly_candidates(queue,monthly_state,now)
    cooldown_skips=[];history_skips=[];chain_skips=[];legacy_audit_due=[]
    for row in sorted(queue.values(),key=lambda x:((x['市場'],x['交易日']) not in priority,-len(evidence.get((x['市場'],x['交易日']),{})), -x.get('補一日可完成原價視窗',0),-x.get('尚缺兩日股票',0),-(x['缺檔數']-len(x.get('r27_other_market_review_codes',[]))),-x['缺檔數'],x['市場'],x['交易日'])):
        m,d=row['市場'],row['交易日'];k=m+':'+d
        # R19: historical supplements are immutable but not final. Permit
        # additional official full-day observations through the existing chain.
        # A full or malformed chain is audit-only, not a reason to overwrite it.
        try:
            if len(ar._supplement_chain_paths(p,m,d))>32:
                chain_skips.append({**row,'status':'CHAIN_FULL_AUDIT_REQUIRED'});continue
        except (OSError,ValueError) as exc:
            chain_skips.append({**row,'status':'CHAIN_INVALID_AUDIT_REQUIRED','reason':str(exc)[:180]});continue
        prev=state.get(k,{})
        # R18: the currently deficient H206 pair is time-sensitive. Allow a
        # bounded recheck after six hours; retain seven days for historical
        # no-new-row attempts and one day for source errors/other outcomes.
        hours=6 if (m,d) in priority and prev.get('status')=='NO_NEW_VALID_ROWS' else 168 if prev.get('status')=='NO_NEW_VALID_ROWS' else 24
        if ((m,d) in priority and prev.get('status')=='CONFLICT_OR_SOURCE_ERROR'
                and prev.get('h260r17_transport_retryable') is True):
            hours=2
        # One-time migration: re-observe a high-value historical day after 24h
        # only when the previous successful report lacked per-code diagnostics.
        # A recorded R21 attempt (even source failure) cannot reuse this exception.
        if ((m,d) not in priority and prev.get('status')=='NO_NEW_VALID_ROWS' and not prev.get('r21_audit_attempted')
            and row.get('缺價代號') and row.get('補一日可完成原價視窗',0)>0):
            hours=24;legacy_audit_due.append({'市場':m,'交易日':d,'policy':'ONE_TIME_LEGACY_AUDIT_24H'})
        try:
            at=perf.stamp(prev['at']); next_at=at+timedelta(hours=hours); due=next_at<=now
        except (ValueError,KeyError,TypeError):due=True;next_at=None
        fresh_codes=[]
        if prev.get('status')=='NO_NEW_VALID_ROWS':
            try:
                last=perf.stamp(prev['at'])
                fresh_codes=sorted(c for c,at in evidence.get((m,d),{}).items() if at>last)
            except (ValueError,KeyError,TypeError):pass
        if due or fresh_codes:
            qs[m].append({**row,'r27_cross_report_codes':sorted(evidence.get((m,d),{})),
                          'r27_fresh_cross_report_codes':fresh_codes,
                          'r27_cooldown_bypass':bool(not due and fresh_codes)})
        else:
            skip={**row,'last_status':prev.get('status'),'next_retry_at':next_at.isoformat() if next_at else None,'cooldown_hours':hours}
            (cooldown_skips if (m,d) in priority else history_skips).append(skip)
    while n<budget and any(qs.values()):
        for m in ar.URLS:
            if n>=budget:break
            if not qs[m] or fail[m]>=3:qs[m]=[];continue
            x=qs[m].pop(0);d=x['交易日'];k=m+':'+d;n+=1
            try:
                params={'date':d.replace('-',''),'type':'ALLBUT0999','response':'json'} if m=='TWSE' else {'date':d.replace('-','/'),'type':'EW','response':'json'}
                raw=ar._get(http,ar.URLS[m],params,timeout)
                # Clock for live download is actual observation, not the run start.
                obs=perf.stamp(datetime.now(ar.TZ)) if live else now
                count=ar.save_supplement(p,m,d,raw,obs.isoformat());added+=count;fail[m]=0
                v={'status':'ADDED' if count else 'NO_NEW_VALID_ROWS','added':count}
                if x.get('缺價代號'):
                    try:v['daily_gap_audit']=daily_gap_audit(raw,m,d,obs.isoformat(),x['缺價代號'])
                    except Exception as exc:v['daily_gap_audit_error']=str(exc)[:180]
            except Exception as e:
                fail[m]+=1;v={'status':'CONFLICT_OR_SOURCE_ERROR','added':0,'reason':str(e)[:180]}
                import requests
                v['h260r17_transport_retryable']=bool(isinstance(e,(TimeoutError,requests.exceptions.Timeout,requests.exceptions.ConnectionError)) or (type(e) is RuntimeError and str(e) in {'HTTP 408','HTTP 429','HTTP 500','HTTP 502','HTTP 503','HTTP 504','HTTP 520','HTTP 522','HTTP 524','HTTP 525'}))
            # Preserve a previously verified dated audit on failed re-observation.
            # Its original observation time is never advanced by the error.
            previous_audit=state.get(k,{}).get('daily_gap_audit')
            stamp=perf.stamp(datetime.now(ar.TZ)) if live else now
            if 'daily_gap_audit' not in v and scope22.valid_daily(k,previous_audit,stamp):
                v['daily_gap_audit']=previous_audit;v['r22_prior_audit_retained']=True
            state[k]={**v,'r21_audit_attempted':True,'at':stamp.isoformat()};tried.append({**x,**state[k]})
            wall.sleep(pause)
    now=perf.stamp(datetime.now(ar.TZ)) if live else now;after=gaps(root,now);out={'version':VERSION,'asof':now.isoformat(),'before_coverage':before['coverage'],'after_coverage':after['coverage'],'new_valid_rows':added,'requests':n,'attempts':state,'tried':tried,'archive_errors':after['archive_errors'],'h206_priority_days':list(priority.values()),'h206_priority_error':priority_error,'h206_cooldown_skips':cooldown_skips,'history_cooldown_skips':history_skips,'history_chain_skips':chain_skips,'history_window_before':before.get('history_window',{}),'history_window_after':after.get('history_window',{}),'history_queue_count':len(queue),'r21_legacy_audit_candidates':legacy_audit_due,'r21_gap_evidence':evidence_gap_summary(after,state,monthly_state,now),'trade_authority_changed':False}
    out['r27_recovery_focus']={'version':'H259-R27','scope':'EXACT_CURRENT_MISSING_STOCK_DAY_MONTHLY_EVIDENCE_ONLY',
        'targeted_stock_days':sum(len(v) for v in evidence.values()),'targeted_market_days':len(evidence),
        'other_market_identity_reviews':[{'source_market':r['市場'],'code':r['股票代號'],**r['r27_other_market_review']} for r in after.get('stock_gaps',[]) if r.get('r27_other_market_review')],
        'excluded_from_formal_universe':0,
        'cross_report_requests':sum(bool(x.get('r27_cross_report_codes')) for x in tried),
        'fresh_evidence_bypasses':sum(bool(x.get('r27_cooldown_bypass')) for x in tried),
        'formal_acceptance_changed':False}
    out['r22_scope_governance']=scope22.build(after,state,monthly_state,now)
    try:
        from godpick_h259r23_market_events import build as event_review
        out['r23_event_governance']=event_review(root,after,out['r22_scope_governance'],now)
    except Exception as exc:
        out['r23_event_governance']={'version':'H259-R23','status':'AUDIT_PENDING','reason':type(exc).__name__+': '+str(exc)[:150],'formal_acceptance_changed':False}
    try:
        from godpick_h259r24_session_review import build as session_review
        out['r24_session_review']=session_review(after,out['r22_scope_governance'],out['r23_event_governance'],now)
    except Exception as exc:
        out['r24_session_review']={'version':'H259-R24','status':'AUDIT_PENDING','reason':type(exc).__name__+': '+str(exc)[:150],'formal_acceptance_changed':False}
    try:
        from godpick_h259r25_roster_governance import build as roster_review
        out['r25_roster_governance']=roster_review(root,after,out['r24_session_review'],out['r23_event_governance'],now)
    except Exception as exc:
        out['r25_roster_governance']={'version':'H259-R25','status':'AUDIT_PENDING','reason':type(exc).__name__+': '+str(exc)[:150],'formal_acceptance_changed':False}
    ar._write(root/REL,ar._seal(out));return out


def capture_audit(root,now,t,j,b):
    market=perf.Market(root,now);day=now.date().isoformat();cut=now.time()>=time(18,15);rows=[]
    def add(stage,status,detail):rows.append({'環節':stage,'狀態':status,'說明':detail})
    add('當日盤後窗口','READY' if cut else 'WAIT','18:15後才可建立當日研究，不回填')
    add('官方當日交易日曆','READY' if market.today_confirmed(day) else 'WAIT','當日盤後觀測需核實，非工作日不猜測')
    for m in ar.URLS:
        q=market.quotes(m,day);add(m+' 同日行情','READY' if q else 'WAIT',f'{len(q)} 檔有效行情')
    add('H193 財技研究','READY' if j['same_session'] and j['market_day']==day else 'WAIT',str(j['counts']))
    for name,path in [('H194','h194/signals'),('H208','h209/signals'),('H211','h211/daily')]:
        f=Path(root)/'data'/path/(day+'.json.gz')
        try:
            v=ar._read(f);ts=perf.stamp(v.get('created_at',v.get('asof')));valid=ts<=now and ts.date().isoformat()==day and ts.time()>=time(18,15) and bool(v.get('rows'))
            add(name+' 當日封存','PRESENT' if valid else 'WAIT',f"{len(v.get('rows',[]))} 筆；封存存在不等於完整策略驗證")
        except FileNotFoundError:add(name+' 當日封存','WAIT','未建立；不可事後回填')
        except Exception as e:add(name+' 當日封存','ERROR',str(e)[:160])
    add('H209 成熟淨績效','READY' if b['valid_rows'] else 'WAIT',f"有效 {b['valid_rows']}／成熟策略列 {b['mature_strategy_rows']}；{b['pending']}")
    for name,rel in [('H190','h190/health.json'),('H194','h194/latest.json.gz'),('H209','h209/latest.json.gz')]:
        try:
            v=ar._read(Path(root)/'data'/rel);ts=perf.stamp(v.get('asof',v.get('observed_at')))
            if ts<=now:add(name+' 上次排程','OBSERVED',ts.isoformat()+'｜'+str(v.get('capture_status',v.get('status','')))[:200])
        except (OSError,ValueError,TypeError,KeyError):pass
    return rows


def attribution(detail):
    """Describe realized simulated outcomes only; NOT causal explanations."""
    out=[];summary=Counter()
    for r in detail:
        status=r['status'];net=r.get('net_return');raw=r.get('raw_return')
        if status!='VALID_CASH_MODEL':kind='不可歸因／'+status
        elif not isinstance(net,(int,float)) or not math.isfinite(net):kind='淨報酬不合法／待核'
        elif net>=0:kind='非虧損'
        elif isinstance(raw,(float,int)) and raw>=0:kind='原價非負但含成本淨損（模型差額）'
        else:kind='原始價格下跌且淨損'
        summary[r['市場'],r['策略'],r['期間'],kind]+=1
        out.append({k:r.get(k) for k in ('研究日','市場','股票代號','股票名稱','策略','期間','進場日','出場日','訊號來源','status','raw_return','net_return','cash_dividend','net_pnl','events')}|{'結果分類':kind,'限制':'描述性分類，非因果推論；策略列可重疊'})
    return out,[{'市場':m,'策略':s,'期間':n,'結果分類':k,'策略列數':v} for (m,s,n,k),v in sorted(summary.items())]


def run(root=ROOT,now=None,*,technical=None,market_report=None):
    from godpick_h193_joint_decision import run as joint
    from godpick_h206_market_gap import build
    from godpick_h209_rolling_backtest import run as backtest
    root=Path(root);now=perf.stamp(now or datetime.now(ar.TZ));t=technical if technical is not None else tech.run(root,now=now,top=100);g=gaps(root,now,t);j,_=joint(root,now=now,technical=t);b=backtest(root,now=now);m=market_report if market_report is not None else build(root,now)
    intersections=[];cnt=Counter();audit={(x['市場'],x['股票代號']):x for x in j['audit']}
    for x in j['audit']:
        if x['研究分級'] not in ('財報研究','雙證據研究','技術研究'):continue
        c=x.get('H211技術證據') or {};kind='已入雙證據' if x['研究分級']=='雙證據研究' else '財報條件未交叉' if x['研究分級']=='技術研究' else '技術資料缺口' if not c else '流動性未通過' if not c.get('流動性通過') else '技術已計算／未入池'
        cnt[x['市場'],kind]+=1;intersections.append({k:x.get(k) for k in ('市場','股票代號','股票名稱','研究分級','技術研究池','財報研究池','技術缺口','財報缺口','H198階段')}|{'交叉診斷':kind})
    leaders=[]
    for x in m['rows']:
        a=audit.get((x['市場'],x['股票代號']),{});same=j['market_day']==m['day'] and j['same_session'];c=a.get('H211技術證據') or {};prior=x.get('前日研究對帳','')
        why='同日技術證據未核' if not same else '已入同日技術研究' if a.get('技術研究池') else '技術資料缺口' if not c else '流動性未通過' if not c.get('流動性通過') else '已計算未入技術池'
        leaders.append({**x,'同日技術診斷':why,'前日判定':prior,'限制':'事後強勢比較，不是前日可預測或正式漏選證明'})
    outcomes,summ=attribution(b['detail']);h={}
    try:
        v=ar._read(root/REL)
        if v.get('version')==VERSION and perf.stamp(v['asof'])<=now:h=v
    except (OSError,ValueError,TypeError,KeyError):pass
    return {'version':VERSION,'asof':now.isoformat(),'status':'RESEARCH_READY' if all(g['coverage'].get(m,{}).get('ratio',0)>=.95 for m in ar.URLS) and b['valid_rows'] and not g['archive_errors'] else 'DATA_PENDING','trade_authority_changed':False,'gap':g,'capture':capture_audit(root,now,t,j,b),'intersection_summary':[{'市場':m,'交叉診斷':k,'檔數':v} for (m,k),v in sorted(cnt.items())],'intersection':intersections,'leaders':leaders,'leader_coverage':m['coverage'],'prior_research':m['prior_research'],'outcomes':outcomes,'outcome_summary':summ,'repair':h,'counts':{'signals':b['signal_count'],'mature_strategy_rows':b['mature_strategy_rows'],'valid_rows':b['valid_rows'],'dual':j['counts']['雙證據研究']}}


def excel(r):
    import openpyxl
    from openpyxl.styles import Font,PatternFill
    from openpyxl.utils import get_column_letter
    w=openpyxl.Workbook();w.remove(w.active)
    data=[('01_主管摘要',[{'版本':r['version'],'觀測時間':r['asof'],'狀態':r['status'],**r['counts']}]),('02_缺口統計',r['gap']['gap_summary']),('03_逐股缺日',r['gap']['stock_gaps']),('04_補抓日期',r['gap']['day_queue']),('05_整日缺口',r['gap']['market_missing']),('06_封存診斷',r['capture']),('07_財技交叉統計',r['intersection_summary']),('08_財技逐股',r['intersection']),('09_強勢對帳',r['leaders']),('10_結果歸因',r['outcome_summary']),('11_成熟逐筆',r['outcomes']),('12_補抓結果',r['repair'].get('tried',[]))]
    for name,rs in data:
        s=w.create_sheet(name);keys=list(dict.fromkeys(k for x in rs for k in x))
        if not keys:s.append(['目前無有效資料；不代表零風險或零勝率']);continue
        s.append(keys)
        for x in rs:
            row=[]
            for k in keys:
                v=x.get(k)
                if isinstance(v,str) and v[:1] in ('=','+','-','@'):v="'"+v
                if isinstance(v,(dict,list)):v=str(v)
                row.append(v)
            s.append(row)
        s.freeze_panes='A2';s.auto_filter.ref=s.dimensions
        for i,k in enumerate(keys,1):
            c=s.cell(1,i);c.font=Font(bold=True,color='FFFFFF');c.fill=PatternFill('solid',fgColor='173A56');s.column_dimensions[get_column_letter(i)].width=min(45,max(13,len(k)*2+3))
            if k in ('raw_return','net_return'):
                for cell in list(s.columns)[i-1][1:]:cell.number_format='0.00%'
    b=io.BytesIO();w.save(b);return b.getvalue()
