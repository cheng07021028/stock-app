# -*- coding: utf-8 -*-
"""R24 read-only session cohorts. No inferred prices, formal eligibility or weights."""
from collections import Counter, defaultdict
from datetime import date
import re
import godpick_h194_performance as perf
VERSION='H259-R24'
MARKETS=('TWSE','TPEX')

def _day(x):
    try:return isinstance(x,str) and date.fromisoformat(x).isoformat()==x
    except ValueError:return False

def _name(x):return re.sub(r'\s+','',str(x or ''))

def build(gap,scope,events,now):
    now=perf.stamp(now)
    sessions=gap.get('expected_sessions',[])
    if (not isinstance(sessions,list) or len(sessions)!=60 or not all(_day(d) for d in sessions)
            or sessions!=sorted(set(sessions)) or sessions[-1]>now.date().isoformat()):
        return {'version':VERSION,'status':'CALENDAR_PENDING','formal_acceptance_changed':False}
    session_set=set(sessions); market_gaps=defaultdict(set); invalid=set(); metadata={}; gaps_by=defaultdict(set)
    for r in gap.get('market_missing',[]):
        market_gaps[r.get('市場')].add(r.get('交易日'))
    for r in gap.get('stock_gaps',[]):
        m,c=r.get('市場'),r.get('股票代號')
        if m not in MARKETS or not isinstance(c,str) or not re.fullmatch('[1-9][0-9]{3}',c):
            if m in MARKETS:invalid.add(m)
            continue
        k=m,c; raw=r.get('缺日期',''); ds=set(raw.split('、')) if isinstance(raw,str) and raw else set()
        if k in metadata or not ds<=session_set or type(r.get('缺日數')) is not int or r['缺日數']!=len(ds):invalid.add(m);continue
        metadata[k]=r;gaps_by[k]=ds
    evidence={}; links={}
    for r in scope.get('rows',[]):
        k=r.get('market'),r.get('code'),r.get('day')
        if k in evidence:invalid.add(k[0])
        evidence[k]=r
    for r in events.get('linked_and_roster_rows',[]):
        k=r.get('market'),r.get('code'),r.get('day')
        if k in links:invalid.add(k[0])
        links[k]=r
    detail=[];out={}
    for m in MARKETS:
        window=gap.get('history_window',{}).get('markets',{}).get(m,{})
        official=gap.get('coverage',{}).get(m,{})
        n=window.get('universe'); complete=window.get('raw_complete'); missing=window.get('raw_missing'); total=window.get('missing_stock_days')
        stock_gaps={c:ds for (market,c),ds in gaps_by.items() if market==m and ds}
        row_keys={(m,c,d) for c,ds in stock_gaps.items() for d in ds}
        consistent=(m not in invalid and all(type(x) is int and x>=0 for x in (n,complete,missing,total)) and n>0
            and complete+missing==n and len(stock_gaps)==missing and len(row_keys)==total
            and official.get('total')==n and row_keys=={k for k in evidence if k[0]==m})
        base={'official_coverage_unchanged':dict(official),'original_universe':n,'excluded_from_formal_universe':0,'technical_valid_60':window.get('technical_valid')}
        if not consistent or market_gaps[m]:
            out[m]={**base,'status':'MARKET_SESSION_OR_EVIDENCE_PENDING','market_missing_days':sorted(d for d in market_gaps[m] if isinstance(d,str))};continue
        # Count raw completeness across fixed trailing windows. These are NOT
        # qualified indicators, alternative denominator, or short-history signals.
        counts={str(w):n-sum(bool(ds&set(sessions[-w:])) for ds in stock_gaps.values()) for w in (20,40,60)}
        categories=Counter();stock_cohorts=Counter()
        for c,ds in sorted(stock_gaps.items()):
            meta=metadata[m,c];name=_name(meta.get('股票名稱'));statuses=[]
            for d in sorted(ds):
                ev=evidence[m,c,d]; link=links.get((m,c,d),{})
                matches=link.get('matches',[])
                # R23 matches code/market, but not historical identity. Require
                # exact normalized name and known observation before using as a
                # research *review* linkage. No event proves full eligibility.
                verified=[]
                for x in matches:
                    if x.get('market')!=m or x.get('code')!=c or not name or _name(x.get('name'))!=name:continue
                    try: observed=perf.stamp(x['observed_at'])
                    except (KeyError,ValueError,TypeError):continue
                    if observed>now or not _day(x.get('start_day')) or not re.fullmatch('[0-9a-f]{64}',str(x.get('raw_sha256',''))):continue
                    if x.get('kind')=='HALT' and _day(x.get('end_day')) and x['start_day']<d<x['end_day']:verified.append('HALT_INTERIOR_REVIEW')
                    elif x.get('kind')=='DELIST' and x['start_day']<=d:verified.append('POST_DELIST_IDENTITY_REVIEW')
                    elif x.get('kind')=='HALT' and d in (x['start_day'],x.get('end_day')):verified.append('HALT_BOUNDARY_REVIEW')
                if ev.get('status')=='POSITIVE_OR_SCOPE_CONFLICT_REVIEW':kind='PRICE_OR_SCOPE_CONFLICT_REVIEW'
                elif len(set(verified))>1:kind='EVENT_CONFLICT_REVIEW'
                elif verified:kind=verified[0]
                elif matches:kind='EVENT_IDENTITY_OR_DATE_PENDING'
                elif ev.get('pre_listing_review_only') and meta.get('名冊狀態')=='PRESENT_CURRENT_ROSTER' and _day(meta.get('名冊上市日')) and d<meta['名冊上市日']:kind='PRE_LISTING_ROSTER_REVIEW'
                elif ev.get('status')=='DUAL_REPORT_ZERO_ACTIVITY_ONLY':kind='DUAL_ZERO_NOT_EXCLUSION_PROOF'
                elif ev.get('status')=='NO_VALID_DATED_EVIDENCE':kind='MISSING_EVIDENCE'
                else:kind='OTHER_SOURCE_REVIEW'
                categories[kind]+=1;statuses.append(kind)
            latest=next((i for i,d in enumerate(reversed(sessions)) if d in ds),60)
            cohort='RAW_TAIL_40_PLUS_REVIEW' if latest>=40 else 'RAW_TAIL_20_39_REVIEW' if latest>=20 else 'RAW_TAIL_UNDER_20_REVIEW'
            stock_cohorts[cohort]+=1
            detail.append({'market':m,'code':c,'name':meta.get('股票名稱'),'missing_days':len(ds),'raw_contiguous_tail_sessions':latest,'cohort':cohort,'review_counts':dict(Counter(statuses)),'formal_eligible':False,'research_signals_generated':False})
        out[m]={**base,'status':'DIAGNOSTIC_READY','raw_complete_by_fixed_window':counts,'raw_complete_ratio_by_fixed_window':{w:v/n for w,v in counts.items()},'missing_stock_days':total,'gap_review_counts':dict(categories),'incomplete_stock_cohorts':dict(stock_cohorts),'roster_unavailable_stock_count':sum(metadata[m,c].get('名冊狀態')=='ROSTER_UNAVAILABLE' for c in stock_gaps)}
    return {'version':VERSION,'status':'REVIEW_ONLY','asof':now.isoformat(),'window_start':sessions[0],'window_end':sessions[-1],'markets':out,'stock_reviews':detail,'event_source_status':{k:v.get('latest_status') for k,v in events.get('sources',{}).items()},'formal_acceptance_changed':False,'trade_authority_changed':False,'research_signals_generated':False}
