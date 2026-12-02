# -*- coding: utf-8 -*-
"""Evidence-specific market lifecycle routing. No inferred prices or identity writes.
Known events are explicit, date-bounded where necessary. Unlisted instruments
remain pending, not successful or silently removed from the audit denominator.
"""
from copy import copy

TRANSFER_DAY='2026-07-16'
TRANSFER_SOURCE='https://www.tpex.org.tw/storage/eb_data/11507/11500666361.html'
TRANSFER={'code':'5236','effective':TRANSFER_DAY,'from':'TPEX','to':'TWSE','source':TRANSFER_SOURCE}
CONVERSION_SOURCE='https://dsp.tpex.org.tw/web/announcement/announcement_detail.php?content_file=MTE1MDAwNTU0NDEuaHRtbA%3D%3D&content_number=MTE1MDAwNTU0NDE%3D'
STOP_SOURCE='https://www.tpex.org.tw/storage/eb_data/11508/11500050581.html'
# Review bounds reflect the uploaded 2026-12-02 queue and independently
# observed emerging-market evidence. Not a permanent market master.
EMERGING={
 '6707':('2026-05-07','2026-12-02','https://goodinfo.tw/tw/BasicInfo.asp?STOCK_ID=6707'),
 '3585':('2026-06-26','2026-12-02','https://www.tpex.org.tw/storage/eb_data/11505/1150100908.html'),
 '7853':('2026-07-03','2026-12-02','https://ic.tpex.org.tw/company_basic.php?stk_code=7853'),
 '7669':('2026-07-06','2026-11-27','https://www.tpex.org.tw/storage/eb_data/11411/11400089811.html'),
}


def cross_transfer(ident,end):
    _,m,c,d=ident
    return m=='TPEX' and c=='5236' and d<TRANSFER_DAY<=end


def route_market(m,c,d):
    return 'TWSE' if m=='TPEX' and c=='5236' and d>=TRANSFER_DAY else m


def scope_review(m,c,d,a=None):
    """A routing review is not a price or proof of suspension by absence.
    When supplied, the archive wins over a possible emerging-market review:
    do not suppress a missing quote when either partition is unverified or an
    observed quote contradicts the review.
    """
    if m!='TPEX':return None
    if c=='5236' and d>=TRANSFER_DAY:
        if a is not None and d in a.bars.get((m,c),{}):return None
        return {'scope_status':'VERIFIED_MARKET_TRANSFER','target_market':'TWSE','scope_source':TRANSFER_SOURCE}
    if c=='5371' and d>='2026-08-24':
        if a is not None and d in a.bars.get((m,c),{}):return None
        return {'scope_status':'OFFICIAL_CONVERSION_REVIEW' if d>='2026-09-03' else 'OFFICIAL_TRADING_STOP', 'scope_source':CONVERSION_SOURCE if d>='2026-09-03' else STOP_SOURCE, 'successor':'3718'}
    x=EMERGING.get(c)
    if x and x[0]<=d<=x[1]:
        if a is not None:
            if not all(d in a.markets.get(k,{}) for k in ('TWSE','TPEX')):return None
            if any(d in a.bars.get((k,c),{}) for k in ('TWSE','TPEX')):return None
        return {'scope_status':'EMERGING_SCOPE_REVIEW','scope_source':x[2]}
    return None


def routed_archive(a,ident):
    """Read-only per-record projection; no dual-market union without a known
    same-code official transfer, and no synthesis of absent or conflicting bars.
    Both market partitions are required for each projected session.
    """
    if not cross_transfer(ident,a.latest):return a
    _,m,c,_=ident
    key=(m,c)
    old=a.bars.get(key,{})
    new=a.bars.get(('TWSE',c),{})
    merged={d:v for d,v in old.items() if d<TRANSFER_DAY and d not in new}
    for d,v in new.items():
        if d>=TRANSFER_DAY and d not in old and all(d in a.markets.get(k,{}) for k in ('TPEX','TWSE')):
            merged[d]=v
    b=copy(a);b.bars=dict(a.bars);b.quotes=dict(a.quotes)
    b.bars[key]=merged;b.quotes[key]={d:v[4] for d,v in merged.items()}
    return b


def endpoint_review(a,ident,provider):
    """Expose exact raw close disagreements; never loosen price tolerance."""
    from godpick_h250r7_tracking import positive,_close_match
    _,m,c,d=ident;q=a.quotes.get((m,c),{});out={}
    bars=provider.get('bars',{}) if isinstance(provider,dict) else {}
    if not isinstance(bars,dict):return out
    for label,day in [('start',d),('end',a.latest)]:
        row=bars.get(day);official=positive(q.get(day));raw=positive(row[0]) if isinstance(row,(list,tuple)) and row else None
        out[label]={'day':day,'market':m,'official_close':official,'provider_raw':raw,'match':_close_match(raw,official)}
        if official and raw:out[label]['provider_official_ratio']=round(raw/official,8)
    return out
