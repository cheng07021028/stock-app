# -*- coding: utf-8 -*-
"""R22 evidence-only gap reconciliation. Never changes quotes or research gates."""
from collections import Counter, defaultdict
from datetime import date, time
import re
import godpick_h194_performance as perf

VERSION='H259-R22'
MARKETS=('TWSE','TPEX')
SCOPES={'TWSE':'TWSE_MI_INDEX_ALLBUT0999','TPEX':'TPEX_ROUND_LOT_REPORT_EW'}


def _observed(at,day,now):
    try:
        t=perf.stamp(at); now=perf.stamp(now)
        return date.fromisoformat(day).isoformat()==day and t<=now and (t.date().isoformat()>day or (t.date().isoformat()==day and t.time()>=time(18,15)))
    except (ValueError,TypeError,KeyError,AttributeError):return False


def monthly_evidence(key,entry,now):
    """Merge latest successful per-date observations; an error is not evidence."""
    try:m,c,month=key.split(':')
    except (ValueError,AttributeError):return {}
    if m not in MARKETS or not isinstance(entry,dict):return {}
    out={}
    def add(day,at,row):
        if not isinstance(day,str) or day[:7]!=month or not isinstance(row,dict) or row.get('市場')!=m or row.get('股票代號')!=c or row.get('交易日')!=day or not _observed(at,day,now):return
        if day not in out or perf.stamp(at)>=perf.stamp(out[day]['at']):out[day]={'at':perf.stamp(at).isoformat(),'detail':row}
    prior=entry.get('r22_dated_evidence')
    for day,v in (prior if isinstance(prior,dict) else {}).items():
        if isinstance(v,dict):add(day,v.get('at'),v.get('detail'))
    if entry.get('status')=='EVIDENCE_ONLY':
        for row in entry.get('detail') or []:
            if isinstance(row,dict):add(row.get('交易日'),entry.get('r22_observed_at',entry.get('at')),row)
    return out


def valid_daily(key,audit,now):
    try:
        m,d=key.split(':')
        return (m in MARKETS and isinstance(audit,dict) and audit.get('version')=='H259-R21' and audit.get('market')==m and audit.get('day')==d and audit.get('session_scope')==SCOPES[m] and re.fullmatch('[0-9a-f]{64}',str(audit.get('report_sha256',''))) is not None and _observed(audit.get('observed_at'),d,now) and isinstance(audit.get('rows'),list))
    except (ValueError,TypeError,AttributeError):return False


def is_timeout(exc):
    import requests
    return isinstance(exc,(TimeoutError,requests.exceptions.Timeout))


def classify(daily,monthly):
    ds=daily.get('status','NO_DATED_DAILY_AUDIT');ms=monthly.get('補證狀態','NO_DATED_EVIDENCE')
    dz=ds=='DAILY_REPORT_ZERO_ACTIVITY' and all(daily.get(k)==0 for k in ('reported_shares','reported_amount','reported_trades'))
    mz=ms=='OFFICIAL_ZERO_VOLUME' and monthly.get('月報證據分類')=='ZERO_DISPLAY_ALL_ACTIVITY_FIELDS' and all(monthly.get(k)==0 for k in ('月報顯示量','月報顯示金額','月報顯示筆數'))
    if ds=='DAILY_VALID_QUOTE' or ms in ('CROSS_REPORT_CANDIDATE','SCOPE_REVIEW'):
        return 'POSITIVE_OR_SCOPE_CONFLICT_REVIEW'
    if ds=='DAILY_ZERO_SHARES_SCOPE_REVIEW' or monthly.get('月報證據分類')=='ZERO_DISPLAY_VOLUME_WITH_ACTIVITY':return 'DISPLAY_PRECISION_OR_SCOPE_REVIEW'
    if dz and mz:return 'DUAL_REPORT_ZERO_ACTIVITY_ONLY'
    if dz or mz:return 'ONE_REPORT_ZERO_ACTIVITY_ONLY'
    if ds=='NO_DATED_DAILY_AUDIT' and ms in ('NO_DATED_EVIDENCE','SOURCE_ERROR'):return 'NO_VALID_DATED_EVIDENCE'
    if ds=='NO_DATED_DAILY_AUDIT' or ms in ('NO_DATED_EVIDENCE','SOURCE_ERROR'):return 'ONE_SOURCE_DATED_REVIEW'
    return 'BOTH_REPORTS_NO_VALID_QUOTE_REVIEW'


def build(gap,state,monthly_state,now):
    """Two tracks: unchanged official coverage; disjoint gap evidence cohorts.
    A complete scope explanation is not proof of trading ineligibility.
    """
    now=perf.stamp(now);mo={};da={};errors={};de={}
    for k,v in monthly_state.items():
        if not isinstance(v,dict):continue
        try:m,c,month=k.split(':')
        except ValueError:continue
        for d,x in monthly_evidence(k,v,now).items():mo[m,c,d]=x
        if v.get('status')=='ERROR':
            for d in v.get('requested_days',[]):
                if isinstance(d,str) and d[:7]==month and _observed(v.get('at'),d,now):errors[m,c,d]=v.get('reason','SOURCE_ERROR')
    for k,v in state.items():
        if not isinstance(v,dict):continue
        audit=v.get('daily_gap_audit',{})
        if valid_daily(k,audit,now):
            for r in audit['rows']:
                if isinstance(r,dict) and r.get('code'):da[audit['market'],r['code'],audit['day']]=(r,audit)
        if v.get('status')=='CONFLICT_OR_SOURCE_ERROR':
            try:m,d=k.split(':')
            except ValueError:continue
            if _observed(v.get('at'),d,now):de[m,d]=v.get('reason','SOURCE_ERROR')
    details=[]; seen=set(); counts={m:Counter() for m in MARKETS}; stocks={m:defaultdict(list) for m in MARKETS}; listing={m:set() for m in MARKETS}
    for r in gap.get('stock_gaps',[]):
        m,c=r.get('市場'),r.get('股票代號')
        if m not in MARKETS or not c:continue
        for d in r.get('缺日期','').split('、'):
            if not d or (m,c,d) in seen:continue
            try:
                if date.fromisoformat(d).isoformat()!=d or d>now.date().isoformat():continue
            except ValueError:continue
            k=(m,c,d);seen.add(k);dr,a=da.get(k,({},{}));mr=mo.get(k,{});mr_detail=mr.get('detail',{});status=classify(dr,mr_detail)
            counts[m][status]+=1;stocks[m][c].append(status)
            ld=r.get('名冊上市日');pre=bool(r.get('名冊狀態')=='PRESENT_CURRENT_ROSTER' and isinstance(ld,str) and d<ld)
            if pre:listing[m].add(c)
            details.append({'market':m,'code':c,'day':d,'status':status,'daily_status':dr.get('status'),'daily_observed_at':a.get('observed_at'),'daily_report_sha256':a.get('report_sha256'),'monthly_status':mr_detail.get('補證狀態'),'monthly_observed_at':mr.get('at'),'monthly_scope':mr_detail.get('月報證據分類'),'latest_monthly_error':errors.get(k),'latest_daily_error':de.get((m,d)),'roster_status':r.get('名冊狀態','ROSTER_UNAVAILABLE'),'pre_listing_review_only':pre})
    result={}
    for m in MARKETS:
        official=dict(gap.get('coverage',{}).get(m,{}));window=gap.get('history_window',{}).get('markets',{}).get(m,{})
        sc=Counter()
        for vals in stocks[m].values():
            if 'POSITIVE_OR_SCOPE_CONFLICT_REVIEW' in vals:kind='POSITIVE_OR_SCOPE_CONFLICT_REVIEW'
            elif 'DISPLAY_PRECISION_OR_SCOPE_REVIEW' in vals:kind='DISPLAY_PRECISION_OR_SCOPE_REVIEW'
            elif 'NO_VALID_DATED_EVIDENCE' in vals:kind='HAS_UNINVESTIGATED_GAP'
            elif all(x=='DUAL_REPORT_ZERO_ACTIVITY_ONLY' for x in vals):kind='ALL_GAPS_DUAL_REPORT_ZERO_ACTIVITY_ONLY'
            else:kind='DATED_GAPS_REQUIRE_REVIEW'
            sc[kind]+=1
        total=sum(counts[m].values()); evidenced=total-counts[m]['NO_VALID_DATED_EVIDENCE'];universe=window.get('universe',official.get('total'));valid=window.get('technical_valid',official.get('valid'))
        result[m]={'official_coverage_unchanged':official,'original_universe':universe,'raw_complete':window.get('raw_complete'),'technical_research_valid':valid,'research_subset_only':True,'excluded_from_formal_universe':0,'missing_stock_days':total,'dated_evidence_stock_days':evidenced,'dated_evidence_ratio':evidenced/total if total else None,'gap_status_counts':dict(counts[m]),'missing_stock_count':len(stocks[m]),'stock_scope_counts':dict(sc),'pre_listing_review_stock_count':len(listing[m]),'formal_minimum_95':window.get('minimum_95'),'formal_technical_gap_to_95':window.get('technical_gap_to_95')}
    return {'version':VERSION,'scope':'EVIDENCE_REVIEW_ONLY_NO_DENOMINATOR_CHANGE','asof':now.isoformat(),'markets':result,'rows':details,'trade_authority_changed':False,'formal_acceptance_changed':False}
