"""R16: target H206 paired quote gaps; evidence only, never change denominator.
All observations use existing official archive and bounded H212/H213 workers.
"""
from datetime import date
from math import ceil
import re
from pathlib import Path


def pair_targets(snapshot):
    """Return valid market/code/month requests, one-day gaps before two-day gaps."""
    try:
        prev, day = snapshot['previous_day'], snapshot['day']
        if date.fromisoformat(prev) >= date.fromisoformat(day): return {}
    except (KeyError, ValueError, TypeError): return {}
    out = {}
    for market, cv in (snapshot.get('coverage') or {}).items():
        if market not in ('TWSE','TPEX') or not isinstance(cv,dict): continue
        n, valid = cv.get('主檔一般股'), cv.get('雙日有價')
        if type(n) is not int or type(valid) is not int or not 0 <= valid <= n or not n or valid*100 >= n*95: continue
        g = cv.get('缺價代號') or {}
        try:
            a,b = (set(g[k]) for k in ('前日缺價','當日缺價'))
            if any(not isinstance(c,str) or not re.fullmatch(r'[1-9]\d{3}',c) for c in a|b): continue
            if len(a|b)!=n-valid: continue
        except (KeyError,TypeError): continue
        for c in sorted(a|b):
            dates = ({prev} if c in a else set()) | ({day} if c in b else set())
            for month in {d[:7] for d in dates}:
                out[market,c,month] = {'days':{d for d in dates if d[:7]==month},'priority':len(dates)}
    return out


def audit(root,snapshot,now):
    import godpick_h190_market_archive as ar
    import godpick_h194_performance as perf
    import godpick_h259r22_scope_governance as scope22
    from collections import Counter
    from godpick_h214_universe import load_rosters
    from godpick_h212_data_recovery import VERSION as V212, REL as R212
    from godpick_h213_quality_gate import VERSION as V213, REL as R213
    now=perf.stamp(now); root=Path(root); targets=pair_targets(snapshot)
    out={'version':'H259-R16','scope':'READ_ONLY_NO_DENOMINATOR_CHANGE','markets':{},'rows':[],'errors':[]}
    if not targets:return out
    try:rosters,errs=load_rosters(root,now);out['errors'].extend(errs)
    except Exception as e:rosters={};out['errors'].append('ROSTER:'+type(e).__name__)
    def state(path,version):
        try:
            r=ar._read(path)
            if r.get('version')!=version or perf.stamp(r['asof'])>now: raise ValueError('invalid receipt')
            return r.get('attempts',{})
        except FileNotFoundError:return {}
        except Exception as e:out['errors'].append(version+':'+type(e).__name__);return {}
    daily=state(root/R212,V212); monthly=state(root/R213/'monthly_health.json',V213)
    grouped={}
    for (m,c,month),v in targets.items():grouped.setdefault((m,c),set()).update(v['days'])
    for (m,c),dates in sorted(grouped.items(),key=lambda x:(len(x[1]),x[0])):
        cv=snapshot['coverage'][m]; n=cv['主檔一般股']; valid=cv['雙日有價']; rr=rosters.get(m)
        listing=(rr or {}).get(c,{}).get('listing_day')
        roster_state='ROSTER_UNAVAILABLE' if rr is None else 'PRESENT_CURRENT_ROSTER' if c in rr else 'ABSENT_CURRENT_ROSTER_NOT_DELIST_PROOF'
        market=out['markets'].setdefault(m,{'universe':n,'paired':valid,'minimum':ceil(n*95/100),'additional_pairs_needed':max(0,ceil(n*95/100)-valid),'single_day_gaps':0,'both_day_gaps':0,'roster_absent':0})
        market['single_day_gaps' if len(dates)==1 else 'both_day_gaps']+=1
        market['roster_absent']+=int(rr is not None and c not in rr)
        for d in sorted(dates):
            a=daily.get(m+':'+d,{}) or {}; b=monthly.get(':'.join((m,c,d[:7])),{}) or {}
            # Reject future/stale-for-target individual attempt; no inferred zero price.
            def observed(x):
                try:return d<=perf.stamp(x['at']).date().isoformat() and perf.stamp(x['at'])<=now
                except (KeyError,ValueError,TypeError):return False
            monthly_entry=scope22.monthly_evidence(':'.join((m,c,d[:7])),b,now).get(d,{})
            monthly_detail=monthly_entry.get('detail',{})
            evidence=monthly_detail.get('補證狀態')
            daily_audit=a.get('daily_gap_audit')
            matched=[x for x in daily_audit.get('rows',[]) if isinstance(x,dict) and x.get('code')==c] if scope22.valid_daily(m+':'+d,daily_audit,now) else []
            daily_detail=matched[0] if len(matched)==1 else {}
            classification=scope22.classify(daily_detail,monthly_detail)
            out['rows'].append({'市場':m,'股票代號':c,'缺價日':d,'尚缺日數':len(dates),'名冊狀態':roster_state,'名冊上市日':listing,'H212狀態':a.get('status','NO_ATTEMPT') if observed(a) else 'NO_CURRENT_ATTEMPT','H212時間':a.get('at') if observed(a) else None,'H213狀態':evidence or (('ERROR' if b.get('status')=='ERROR' else 'NO_DATE_EVIDENCE') if observed(b) else 'NO_CURRENT_ATTEMPT'),'H213時間':b.get('at') if observed(b) else None,'H213錯誤':b.get('reason') if observed(b) else None, '同日官方日報狀態':daily_detail.get('status','NO_DATED_DAILY_AUDIT'), '跨來源缺口分類':classification, '月報原觀測時間':monthly_entry.get('at')})
    out['classification']={m:dict(Counter(x['跨來源缺口分類'] for x in out['rows'] if x['市場']==m)) for m in out['markets']}
    return out
