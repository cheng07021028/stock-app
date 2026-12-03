# -*- coding: utf-8 -*-
"""Strict corporate-action-supported provider candidate. Never official total return.
Requires full daily archive and positive, re-readable official reference receipts.
"""
from pathlib import Path
import math,re
from collections import defaultdict
VERSION='H258R30_EVENT_SCALE_V1'

def _index_for_proof(a,ident,events):
    from godpick_h258r28_actions import verify_receipt
    _,m,c,d=ident
    root=getattr(a,'project_root',None)
    if root is None: return None
    ix=defaultdict(dict)
    for event in events:
        for sha in event['receipts']:
            if not re.fullmatch(r'[0-9a-f]{64}',sha):return None
            path=Path(root)/'data/h190/actions_r28'/m/event['day'][:7]/(sha+'.json.gz')
            v=verify_receipt(path,a.cal.now)
            for e in v['events']:
                if e['code']==c:
                    key=(e['day'],e['kind'],e['before'],e['reference'])
                    ix[m,c].setdefault(key,set()).add(sha)
    return ix

def _proof(row,a,ident,provider,index,day):
    from godpick_h250r7_tracking import positive,_close_match
    from godpick_h250r2_nday import months
    from godpick_h258r19_market_scope import cross_transfer
    from godpick_h258r28_actions import review
    from copy import copy
    _,m,c,d=ident
    if cross_transfer(ident,day) or day not in a.cal.dayset or d not in a.cal.dayset or day>a.latest or d>=day:return None
    if any(x not in a.cal.cal for x in months(d,day)):return None
    if provider.get('symbol')!=c+('.TW' if m=='TWSE' else '.TWO') or not re.fullmatch(r'[0-9a-f]{64}',str(provider.get('sha256',''))):return None
    a=copy(a);a.latest=day
    rev=review(a,ident,index)
    if rev['status']!='ACTION_EVENT_CORROBORATED':return None
    events=rev['events'];q=a.quotes.get((m,c),{});bars=provider.get('bars',{});base=positive(a.base(row,ident));sessions=[x for x in a.cal.days if d<=x<=day]
    if not base or not events or len(sessions)<2:return None
    # Only exact official reference-price ratios. Do not infer an event from a jump.
    raw=[]
    for x in sessions:
        close=positive(q.get(x));v=bars.get(x)
        if not close or not isinstance(v,(list,tuple)) or len(v)!=2 or not all(positive(k) for k in v):return None
        if not all(x in a.markets.get(k,{}) for k in ('TWSE','TPEX')) or x in a.quotes.get(('TPEX' if m=='TWSE' else 'TWSE',c),{}):return None
        factor=math.prod(e['reference']/e['before'] for e in events if e['day']>x)
        if not .001<=factor<=1000 or not _close_match(v[0]/factor,close):return None
        raw.append([x,float(v[0]),float(v[1])])
    if _close_match(raw[0][1],q[d]) or not _close_match(raw[-1][1],q[day]):return None
    val=round((raw[-1][2]/raw[0][2]*q[d]/base-1)*100,2)
    if not math.isfinite(val):return None
    return {'version':VERSION,'identity':list(ident),'day':day,'symbol':provider['symbol'],'source_sha256':provider['sha256'],'base':base,'events':events,'sessions':raw,'value':val,'basis':'OFFICIAL_EVENT_SCALE_PROVIDER_CANDIDATE_NOT_OFFICIAL_TOTAL_RETURN_OR_FILL'}

def delta(row,a,ident,provider,index):
    from godpick_h250r7_tracking import ADJ_VALUE,ADJ_PROOF,compact
    try:
        p=_proof(row,a,ident,provider,index,a.latest)
        if p is None:return {},'OFFICIAL_RAW_MISMATCH'
        ix=_index_for_proof(a,ident,p['events'])
        if ix is None or _proof(row,a,ident,provider,ix,a.latest)!=p:return {},'ACTION_RECEIPT_UNVERIFIED'
        return {ADJ_VALUE:p['value'],ADJ_PROOF:compact(p)},'ADJUSTED_CORROBORATED'
    except (OSError,ValueError,KeyError,TypeError,OverflowError,ZeroDivisionError,AttributeError):return {},'ACTION_RECEIPT_UNVERIFIED'

def valid(row,a,ident,p,day):
    from godpick_h250r7_tracking import ADJ_VALUE,number
    try:
        ix=_index_for_proof(a,ident,p['events']);seq=p['sessions'];bars={x:(r,v) for x,r,v in seq}
        if ix is None or len(bars)!=len(seq):return False
        fresh=_proof(row,a,ident,{'bars':bars,'symbol':p['symbol'],'sha256':p['source_sha256']},ix,day)
        return fresh is not None and fresh==p and number(row.get(ADJ_VALUE))==p['value']
    except (OSError,ValueError,KeyError,TypeError,OverflowError,ZeroDivisionError,AttributeError):return False
