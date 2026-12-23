"""R12: read-only fresh maturity audit and independent research-day statistics.
No recommendation/weight/history/schedule writes; never fetch quotes in the UI.
"""
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from statistics import mean
from godpick_h250r2_nday import TZ, PERIODS, identity, text
from godpick_h250r9_evidence import effective_identity, saved_nday, resolve
from godpick_h258r22_reference_audit import excluded_from_learning

VERSION = 'H259-R12'


def day_cohorts(groups):
    """Each group is a unique market/code/evidence-anchor day, not an independent trade.
    Equal-date average controls concentration; no forecast, no weight fitting.
    """
    by_day = defaultdict(list)
    for key, vals in groups.items():
        if len(vals) == 1:
            by_day[key[2]].append(next(iter(vals)))
    daily = [{'日期':d,'樣本數':len(v),'平均報酬%':round(mean(v),4),
              '正報酬比例%':round(100*sum(x>0 for x in v)/len(v),2)}
             for d,v in sorted(by_day.items())]
    # Never treat correlated observations or a tiny number of dates as a model.
    return {'samples':sum(map(len,by_day.values())), 'distinct_anchor_days':len(daily),
            'equal_day_mean_pct':round(mean(mean(v) for v in by_day.values()),4) if daily else None,
            'positive_day_pct':round(100*sum(mean(v)>0 for v in by_day.values())/len(daily),2) if daily else None,
            'max_day_share_pct':round(100*max(map(len,by_day.values()))/sum(map(len,by_day.values())),2) if daily else None,
            'state':'DESCRIPTIVE_ONLY' if daily else 'NO_EVIDENCE',
            'daily':daily[-60:], 'daily_truncated':len(daily)>60}



def verified_zero_period(row,archive,ident,span,now):
    """Classify a still missing N-day price, without changing metric readiness.
    Require exact current gaps and the original dual-report activity proofs.
    A positive price, conflicting duplicate, or missing market partition is
    not evidence of zero activity. No synthetic OHLC or performance.
    """
    from godpick_h250r7_tracking import parse,positive
    from godpick_h258r19_market_scope import routed_archive,route_market
    from godpick_h260_r19_evidence import source_state
    from godpick_h250r10_recovery import VERSION,GAP_FIELDS
    a=routed_archive(archive,ident);_,m,c,_=ident
    doc=parse(row.get(GAP_FIELDS[1]));q=a.quotes.get((m,c),{})
    if doc.get('version')!=VERSION or doc.get('state')!='QUOTE_PENDING':return False
    missing={(route_market(m,c,d),d,c) for d in span if not positive(q.get(d))}
    if not missing or any(d not in a.markets.get(market,{}) for market,d,code in missing):return False
    # Do not accept duplicate conflicting receipts or a receipt for a
    # different date/code/market. Verify the raw activity fields each time.
    receipts={};source_reviews=doc.get('source_review')
    if not isinstance(source_reviews,list):return False
    for v in source_reviews:
        if not isinstance(v,dict):continue
        key=(v.get('market'),v.get('day'),v.get('code'))
        if key in missing:
            if key in receipts:return False
            receipts[key]=v
    return set(receipts)==missing and all(source_state(v,now)=='DUAL_REPORT_ZERO_ACTIVITY_NO_PRICE' for v in receipts.values())


def current_audit(rows, root, *, now=None, archive=None):
    """Fresh *local* official archive validation; a stale calendar never certifies NOT_DUE.
    Uses existing official identity resolution, including closed publication days.
    Does not make network calls or write evidence. A saved proof is not a fresh proof.
    """
    from godpick_h250r7_tracking import load_archive
    from godpick_h250r10_recovery import period_audit
    from godpick_h258_calendar import status
    now=now or datetime.now(TZ); root=Path(root)
    result={'version':VERSION,'scope':'READ_ONLY_LOCAL_OFFICIAL_ARCHIVE', 'asof':now.isoformat(),
            'input_count':len(rows),'calendar':{},'status':'ARCHIVE_PENDING', 'counts':{},'rows':[],
            'due_missing_periods':None,'not_due_periods':None,'trade_authority_changed':False}
    if archive is None:
        calstate=status(root/'data/h190',now);result['calendar']=calstate
        if not calstate.get('ready'):return result
        try:archive=load_archive(root,now)
        except Exception as exc:
            result['archive_error_type']=type(exc).__name__;return result
        if archive.latest!=calstate.get('latest'):
            result['archive_error_type']='CALENDAR_LATEST_MISMATCH';return result
    else:
        # Explicitly injected archive only for deterministic tests / trusted caller.
        result['calendar']={'ready':True,'latest':archive.latest,'source':'INJECTED_ARCHIVE'}
    if not archive.latest:return result
    ids=Counter(text(r.get('record_id')) for r in rows if isinstance(r,dict)); counts={str(n):Counter() for n in PERIODS}
    due=not_due=zero_due=reviewed_due=0; errors=0
    for i,row in enumerate(rows,1):
        row=row if isinstance(row,dict) else {}; orig=identity(row,now)
        detail={'序號':i,'股票代號':orig[2] if orig else '', '推薦發布日':orig[3] if orig else '', '行情基準日':'','有效市場':''}
        reason=None; periods={}; effective=None
        if not orig or ids[orig[0]]!=1:reason='IDENTITY_PENDING'
        elif excluded_from_learning(row):reason='STALE_REFERENCE'
        elif text(row.get('資料來源')) in ('本輪推薦清單','最新推薦快照','godpick_recommend_list.json'):reason='PROJECTION_EXCLUDED'
        else:
            try:
                eff,mapping,why=resolve(row,archive)
                if why:reason=why
                else:
                    effective=identity(eff,now)
                    if not effective:reason='IDENTITY_PENDING'
                    elif effective[3] not in archive.cal.dayset:reason=archive.cal.reason(effective[3])
                    else:
                        detail.update(行情基準日=effective[3],有效市場=effective[1])
                        periods=period_audit(eff,archive,effective)
                        # A mapping inferred from today's archive is not yet a saved receipt.
                        # Verify against the original publication identity too.
            except Exception as exc:
                reason='ROW_AUDIT_ERROR';detail['錯誤類型']=type(exc).__name__;errors+=1
        for n in PERIODS:
            span=archive.cal.span(effective[3],n) if effective and not reason else None
            if reason:state=reason
            elif not span:state=periods.get(str(n),'CALENDAR_GAP')
            elif span[-1]<=orig[3]:state='TARGET_NOT_AFTER_PUBLICATION'
            else:
                state=periods.get(str(n),'PROOF_PENDING')
                if state=='VERIFIED':
                    try:
                        if effective_identity(row,now)!=effective or saved_nday(row,n,now) is None:state='PROOF_PENDING'
                    except (ValueError,TypeError,KeyError,AttributeError,OverflowError):state='PROOF_PENDING'
                if state in ('BASE_PENDING','QUOTE_PENDING','PROOF_PENDING'):due+=1
                if state=='QUOTE_PENDING' and verified_zero_period(row,archive,effective,span,now):
                    zero_due+=1;detail[f'T+{n}缺價證據']='DUAL_REPORT_ZERO_ACTIVITY_NO_PRICE'
                    from godpick_h260_r19_evidence import reviewed_historical_zero
                    from godpick_h250r7_tracking import parse,NPROOF
                    from godpick_h250r10_recovery import GAP_FIELDS
                    entries=parse(row.get(NPROOF)).get('periods') or {}
                    if isinstance(entries,dict) and str(n) not in entries and reviewed_historical_zero(archive,effective,span,parse(row.get(GAP_FIELDS[1])).get('source_review'),now):
                        reviewed_due+=1;detail[f'T+{n}補證狀態']='HISTORICAL_ZERO_NO_PRICE_REVIEWED' 
            if state=='NOT_DUE':not_due+=1
            counts[str(n)][state]+=1;detail[f'T+{n}']=state
            detail[f'T+{n}目標日']=span[-1] if span else ''
        if len(result['rows'])<500:result['rows'].append(detail)
    unknown=sum(v for c in counts.values() for k,v in c.items() if k not in ('VERIFIED','NOT_DUE','BASE_PENDING','QUOTE_PENDING','PROOF_PENDING'))
    result.update(status='AUDIT_PARTIAL' if errors else 'AUDITED',unknown_periods=unknown,counts={n:dict(c) for n,c in counts.items()},due_missing_periods=due,due_zero_activity_periods=zero_due,due_other_pending_periods=due-zero_due,due_reviewed_no_price_periods=reviewed_due,unresolved_due_periods=due-reviewed_due,not_due_periods=not_due,displayed_rows=len(result['rows']),truncated=len(rows)>len(result['rows']))
    return result


def market_review(root, *, now=None, latest=None, refresh_worker=False):
    """Sealed H206 status with explicit reasons; never silently relax 95%."""
    from godpick_h206_market_gap import load
    from math import isfinite
    now=now or datetime.now(TZ)
    try:b=load(root,now)
    except Exception as exc:return {'status':'SOURCE_PENDING','expected_day':latest,'reasons':['LOAD_EXCEPTION'],'error_type':type(exc).__name__}
    if not isinstance(b,dict):b={}
    snapshot_source='LOCAL';remote_diagnostic={}
    if refresh_worker and latest:
        from godpick_h206_market_gap import latest_worker_snapshot
        b,snapshot_source=latest_worker_snapshot(b,latest,now,remote_diagnostic)
    coverage=b.get('coverage') or {}; prior=b.get('prior_research') or {}
    if not isinstance(coverage,dict):coverage={}
    out={'snapshot_day':b.get('day'),'expected_day':latest,'snapshot_status':b.get('status'),
         'snapshot_asof':b.get('asof'),'previous_day':b.get('previous_day'),'coverage':coverage,'snapshot_source':snapshot_source,
         'errors':b.get('errors') or [],'reasons':[],'remote_diagnostic':remote_diagnostic}
    if latest and b.get('day')==latest:
        try:
            from godpick_h259r16_gap_triage import audit
            out['gap_triage']=audit(root,b,now)
        except Exception as exc:
            out['gap_triage']={'status':'AUDIT_PENDING','error_type':type(exc).__name__}
    reasons=out['reasons']
    if not b:reasons.append('SNAPSHOT_MISSING_OR_INVALID')
    if not latest:reasons.append('OFFICIAL_DAY_UNVERIFIED')
    elif b.get('day')!=latest:reasons.append('SNAPSHOT_DAY_MISMATCH')
    if b and b.get('status')!='MARKET_READY':reasons.append('SNAPSHOT_STATUS_NOT_READY')
    if out['errors']:reasons.append('SNAPSHOT_SOURCE_ERRORS')
    if set(coverage)!={'TWSE','TPEX'}:reasons.append('MARKET_COVERAGE_INCOMPLETE')
    for m in ('TWSE','TPEX'):
        v=coverage.get(m);x=v.get('雙日覆蓋率%') if isinstance(v,dict) else None
        if not isinstance(x,(int,float)) or isinstance(x,bool) or not isfinite(x) or not 0<=x<=100:
            reasons.append(m+'_COVERAGE_UNKNOWN')
        else:
            n,k=v.get('主檔一般股'),v.get('雙日有價')
            if type(n) is not int or type(k) is not int or not 0<=k<=n<=100000 or not n:
                reasons.append(m+'_COVERAGE_COUNT_UNVERIFIED')
                if x<95:reasons.append(m+'_COVERAGE_BELOW_95')
            elif k*100<n*95 or x<95:
                reasons.append(m+'_COVERAGE_BELOW_95')
            elif abs(x-round(100*k/n,2))>0.005:
                reasons.append(m+'_COVERAGE_COUNT_MISMATCH')
    if not latest or not b or b.get('day')!=latest or b.get('status')!='MARKET_READY' or out['errors']:
        return {**out,'status':'STALE_OR_PENDING'}
    if reasons:return {**out,'status':'COVERAGE_PENDING'}
    summary=b.get('h251_summary') or {}
    return {**out,'status':'SEALED_RESEARCH_ONLY','prior_research':prior,
            'h251_status':summary.get('status','NOT_AVAILABLE'),'h251_counts':summary.get('counts',{}),
            'notice':'前日研究封存與市場強勢股比較，非正式漏選；H251為同一H206封存的影子審查摘要，不調整正式權重。'}
