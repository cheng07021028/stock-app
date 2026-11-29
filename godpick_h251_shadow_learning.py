# -*- coding: utf-8 -*-
"""H251: evidence-gated, read-only shadow strategy review. Never writes production weights.
Uses independently reconciled H218 frozen signals, NOT mutable page08 returns.
"""
from collections import defaultdict
from datetime import date, datetime, time
from pathlib import Path
import io, math, statistics
import godpick_h190_market_archive as ar
import godpick_h194_performance as p
import godpick_h218_evidence as evidence

VERSION='V191-H251-EVIDENCE-SHADOW'
ROOT=Path(__file__).resolve().parent
TRAIN,HOLD,MIN_GROUP=20,10,3
EDGE,WIN,STEP=.005,.6,.05
PAIRS=(('H194對H209','H194','H209'),('雙證據對技術',p.TIERS[1],p.TIERS[0]),('財報對技術',p.TIERS[1],p.TIERS[2]))

def finite(x):
    return type(x) in (float,int) and math.isfinite(x)

def stamp(x):
    try:return p.stamp(x)
    except (ValueError,TypeError,OverflowError):return None

def day(x):
    try:return date.fromisoformat(x).isoformat() if isinstance(x,str) else None
    except ValueError:return None

def valid(r,target,now):
    dec,obs=stamp(r.get('決策時間')),stamp(r.get('結果觀測時間'))
    v=r.get('淨報酬')
    return bool(r.get('淨績效狀態')=='VALID_CASH_MODEL' and finite(v) and v>-1 and dec and obs and dec<obs<=now and dec.date().isoformat()==r['研究日'] and dec.time()>=time(18,15) and obs.date().isoformat()>=target and (r['訊號來源']!='H194' or r.get('原始績效狀態')=='VERIFIED_RAW'))

def build_windows(detail,now):
    """One window per comparison/market/horizon/date; incomplete cohorts remain explicit.
    Common holdings excluded only for independent source comparison. Duplicate identity blocks the whole window.
    """
    by=defaultdict(list)
    for r in detail:
        src=r.get('訊號來源');mk=r.get('市場');n=r.get('期間');d=r.get('研究日')
        if src not in ('H194','H209') or mk not in ar.URLS or n not in p.HORIZONS or type(n) is not int or not day(d):continue
        if src=='H194' and r.get('研究分級') not in p.TIERS[:3]:continue
        if d>now.date().isoformat():continue
        by[mk,n,d].append(r)
    out=[]
    for (mk,n,d),rr in sorted(by.items()):
        ids=[(r['訊號來源'],r.get('股票代號')) for r in rr]
        badid=any(not isinstance(c,str) or not c.strip() for _,c in ids) or len(set(ids))!=len(ids)
        for name,left,right in PAIRS:
            if name==PAIRS[0][0]:
                a=[r for r in rr if r['訊號來源']==left];b=[r for r in rr if r['訊號來源']==right]
                shared={r.get('股票代號') for r in a}&{r.get('股票代號') for r in b}
                a=[r for r in a if r.get('股票代號') not in shared];b=[r for r in b if r.get('股票代號') not in shared]
            else:
                a=[r for r in rr if r['訊號來源']=='H194' and r.get('研究分級')==left];b=[r for r in rr if r['訊號來源']=='H194' and r.get('研究分級')==right];shared=set()
            # Keep one-sided dates; no silently dropped bad cohorts.
            cohort=a+b
            if not cohort and not shared:continue
            # Include common holdings' target/identity consistency even though not compared.
            scope=rr if name==PAIRS[0][0] else cohort
            targets={r.get('出場日') for r in scope}
            target=next(iter(targets)) if len(targets)==1 else None
            maturity=bool(day(target) and d<target<=now.date().isoformat())
            decs=[stamp(r.get('決策時間')) for r in scope]
            av=[r['淨報酬'] for r in a if maturity and valid(r,target,now)]
            bv=[r['淨報酬'] for r in b if maturity and valid(r,target,now)]
            obs=[stamp(r.get('結果觀測時間')) for r in cohort]
            complete=bool(not badid and maturity and len(a)>=MIN_GROUP and len(b)>=MIN_GROUP and len(av)==len(a) and len(bv)==len(b) and decs and all(decs) and obs and all(obs) and max(decs)<min(obs))
            state='VERIFIED_WINDOW' if complete else 'IDENTITY_CONFLICT' if badid else 'NOT_DUE_OR_CALENDAR_PENDING' if targets=={None} else 'DATA_PENDING'
            out.append({'比較':name,'市場':mk,'期間':n,'研究日':d,'出場日':target if maturity else None,'決策時間':min(decs).isoformat() if decs and all(decs) else None,'結果觀測時間':max(obs).isoformat() if complete else None,'基準組':left,'比較組':right,'基準樣本':len(a),'比較樣本':len(b),'共同股票排除':len(shared),'基準有效':len(av),'比較有效':len(bv),'基準淨均值':statistics.mean(av) if complete else None,'比較淨均值':statistics.mean(bv) if complete else None,'相對淨差':statistics.mean(bv)-statistics.mean(av) if complete else None,'狀態':state})
    return out

def evaluate(windows,now,blocked=False,calendar=None):
    """Fixed thresholds, recent non-overlapping windows, no optimization on holdout.
    A matured incomplete window consumes its slot. Unknown target inside selected range blocks proposal.
    """
    by=defaultdict(list)
    for r in windows:by[r['比較'],r['市場'],r['期間']].append(r)
    out=[]
    for name,left,right in PAIRS:
        for mk in ar.URLS:
            for n in p.HORIZONS:
                rs=sorted(by[name,mk,n],key=lambda r:r['研究日']);chosen=[];start='9999-12-31'
                for r in reversed(rs):
                    if r['出場日'] and r['出場日']<start:
                        chosen.append(r);start=r['研究日']
                chosen.reverse();fixed=chosen[-(TRAIN+HOLD):];a=fixed[:TRAIN] if len(fixed)==TRAIN+HOLD else [];h=fixed[TRAIN:] if a else []
                cut=stamp(h[0]['決策時間']) if h else None
                def good(r,limit):
                    dec,obs=stamp(r['決策時間']),stamp(r['結果觀測時間'])
                    return bool(limit and r['狀態']=='VERIFIED_WINDOW' and finite(r['相對淨差']) and dec and obs and dec<obs<limit and obs.date().isoformat()>=r['出場日'])
                aa=[r['相對淨差'] for r in a if good(r,cut)];hh=[r['相對淨差'] for r in h if good(r,now)]
                # Unknown maturity inside the review interval must not disappear from evidence.
                gap=bool(fixed and any(not r['出場日'] and fixed[0]['研究日']<=r['研究日']<=fixed[-1]['研究日'] for r in rs))
                dup=len({r['研究日'] for r in rs})!=len(rs)
                if fixed and calendar is not None:
                    expected={d for d in calendar.days if fixed[0]['研究日']<=d<=fixed[-1]['研究日']}
                    seen={r['研究日'] for r in rs}
                    # Calendar must cover every intervening session; a missing freeze is not zero performance.
                    ordered=sorted(expected)
                    gap=gap or not ordered or not expected<=seen or calendar.span(ordered[0],len(ordered)-1)!=ordered
                av=statistics.mean(aa) if len(aa)==TRAIN else None;hv=statistics.mean(hh) if len(hh)==HOLD else None
                aw=statistics.mean(x>0 for x in aa) if len(aa)==TRAIN else None;hw=statistics.mean(x>0 for x in hh) if len(hh)==HOLD else None
                state='BASELINE_ONLY';candidate=1.;direction='未確認'
                if blocked or gap or dup:state='EVIDENCE_BLOCKED'
                elif av is not None and hv is not None:
                    state='NO_CONFIRMED_EDGE'
                    for sign in (1,-1):
                        if sign*av>=EDGE and sign*hv>=EDGE and all(statistics.mean(sign*x>0 for x in v)>=WIN for v in (aa,hh)):
                            state='SHADOW_REVIEW_ONLY';candidate=1+sign*STEP;direction=right if sign==1 else left;break
                out.append({'比較':name,'市場':mk,'期間':n,'基準組':left,'比較組':right,'候選日窗':len(rs),'非重疊到期窗':len(chosen),'訓練有效':len(aa),'留出有效':len(hh),'訓練相對差':av,'留出相對差':hv,'訓練比較組勝窗率':aw,'留出比較組勝窗率':hw,'留出首日':h[0]['研究日'] if h else None,'狀態':state,'優勢方向':direction,'比較組影子倍率':candidate,'正式權重倍率':1.0,'用途':'人工審查／不套用正式推薦'})
    return out

def run(root=ROOT,now=None):
    root=Path(root);now=p.stamp(now or datetime.now(ar.TZ));sig=evidence.fingerprint(root);market_sig=ar._archive_manifest(root/'data/h190')[1];source=evidence.run(root,now)
    if p.stamp(source['asof'])!=now:raise ValueError('H251 observation mismatch')
    market=p.Market(root,now)
    windows=build_windows(source['detail'],now);reviews=evaluate(windows,now,blocked=bool(source['errors'] or market.errors),calendar=market)
    if sig!=evidence.fingerprint(root) or market_sig!=ar._archive_manifest(root/'data/h190')[1]:raise RuntimeError('H251 evidence changed during review; retry')
    return {'version':VERSION,'asof':now.isoformat(),'day':source['day'],'status':'EVIDENCE_BLOCKED' if source['errors'] or market.errors else 'SHADOW_REVIEW_ONLY' if any(r['狀態']=='SHADOW_REVIEW_ONLY' for r in reviews) else 'BASELINE_ONLY','counts':{'H194封存':source['counts']['H194封存'],'H209封存':source['counts']['H209封存'],'日窗':len(windows),'已核實日窗':sum(r['狀態']=='VERIFIED_WINDOW' for r in windows),'待審影子建議':sum(r['狀態']=='SHADOW_REVIEW_ONLY' for r in reviews)},'reviews':reviews,'windows':windows,'errors':list(dict.fromkeys(source['errors']+market.errors)),'weight_multiplier':1.0,'trade_authority_changed':False}

def excel(r):
    from openpyxl import Workbook
    from godpick_h219_first_review import table
    w=Workbook();w.remove(w.active)
    for name,rows in [('01_主管摘要',[{'版本':r['version'],'資料日':r['day'],'狀態':r['status'],**r['counts'],'正式權重倍率':1.0,'用途':'含成本模型非實際成交／影子審查'}]),('02_策略樣本外',r['reviews']),('03_逐日完整證據',r['windows']),('04_異常',[{'錯誤':x} for x in r['errors']])]:
        ws=table(w,name,rows)
        for col in ws.iter_cols():
            if col[0].value in ('訓練相對差','留出相對差','訓練比較組勝窗率','留出比較組勝窗率','基準淨均值','比較淨均值','相對淨差'):
                for c in col[1:]:c.number_format='0.00%'
    f=io.BytesIO();w.save(f);return f.getvalue()
