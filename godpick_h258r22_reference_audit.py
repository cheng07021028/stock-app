# -*- coding: utf-8 -*-
"""Detect a common stale reference cohort, never change publication dates/prices.
A matching historical close is evidence of a stale-reference pattern, not proof
of when a recommendation was produced. Quarantine only a fully matched cohort.
"""
from collections import Counter,defaultdict
from datetime import date,timedelta

VERSION='H258R22_STALE_REFERENCE_COHORT_V1'


def cohorts(rows,a):
    from godpick_h250r7_tracking import identity,base_price,text,_close_match
    from godpick_h250r9_evidence import resolve
    ids=Counter(text(r.get('record_id')) for r in rows);groups=defaultdict(list);out={}
    for row in rows:
        ident=identity(row,a.cal.now)
        if not ident or ids[ident[0]]!=1:continue
        if resolve(row,a)[2]!='CLOSED_REFERENCE_PRICE_UNCORROBORATED':continue
        rid,_,code,day=ident;base=base_price(row)
        if base is not None:groups[day].append((rid,code,base))
    for day,items in groups.items():
        codes={c for _,c,_ in items}
        if len(codes)<5:continue
        start=(date.fromisoformat(day)-timedelta(days=30)).isoformat()
        sessions=[d for d in a.cal.days if start<=d<day]
        if not sessions:continue
        matches={}
        for d in sessions[:-1]:
            if not all(d in a.markets.get(m,{}) for m in ('TWSE','TPEX')):continue
            rows_on_day={}
            for rid,c,base in items:
                prices=[(m,a.quotes.get((m,c),{}).get(d)) for m in ('TWSE','TPEX')]
                prices=[(m,p) for m,p in prices if p is not None]
                if len(prices)==1 and _close_match(base,prices[0][1]):rows_on_day[rid]=prices[0]
            if len(rows_on_day)==len(items):matches[d]=rows_on_day
        # A common date across every mismatched row; ambiguous cohorts remain
        # unresolved, not assigned the most convenient historical date.
        if len(matches)!=1:continue
        d,verified=next(iter(matches.items()))
        for rid,c,base in items:
            m,close=verified[rid]
            out[rid]={'version':VERSION,'record_id':rid,'code':c,'publication_day':day,
                'matched_quote_day':d,'matched_market':m,'matched_close':close,'reference':base,
                'cohort_records':len(items),'cohort_distinct_codes':len(codes),
                'disposition':'EXCLUDE_FROM_WEIGHT_LEARNING_PENDING_ORIGINAL_PROVENANCE'}
    return out


def excluded_from_learning(row):
    """Saved, identity-bound H241 audit only. Do not infer from code/date alone."""
    from godpick_h250r7_tracking import parse,text,base_price,_close_match
    from godpick_h250r10_recovery import GAP_FIELDS,VERSION as AUDIT_VERSION
    for field in GAP_FIELDS:
        doc=parse(row.get(field));ref=doc.get('reference_review')
        if doc.get('version')!=AUDIT_VERSION or doc.get('state')!='QUOTE_PENDING' or not isinstance(doc.get('reasons'),list) or 'CLOSED_REFERENCE_PRICE_UNCORROBORATED' not in doc['reasons'] or not isinstance(ref,dict):continue
        e=ref.get('stale_cohort')
        if not isinstance(e,dict):continue
        try:
            if (e['version']==VERSION and e['record_id']==text(row.get('record_id')) and e['code']==text(row.get('股票代號')) and
                e['publication_day']==text(row.get('推薦日期'))[:10].replace('/','-') and
                e['disposition']=='EXCLUDE_FROM_WEIGHT_LEARNING_PENDING_ORIGINAL_PROVENANCE' and
                type(e['cohort_distinct_codes']) is int and e['cohort_distinct_codes']>=5 and
                type(e['cohort_records']) is int and e['cohort_records']>=e['cohort_distinct_codes'] and
                e['matched_market'] in ('TWSE','TPEX') and
                date.fromisoformat(e['matched_quote_day'])<date.fromisoformat(ref['anchor_day'])<date.fromisoformat(e['publication_day']) and
                e['reference']==base_price(row) and _close_match(e['matched_close'],e['reference'])):
                return True
        except (KeyError,TypeError,ValueError):continue
    return False
