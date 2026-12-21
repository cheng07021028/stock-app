"""Independent, conservative evidence-only T+1 base-rate challenger.
Never selects a stock, modifies production weights, or claims causal attribution.
A saved proof's observation date (not its target date) governs availability.
"""
from collections import defaultdict
from datetime import date,datetime
from math import isfinite
from statistics import mean
from godpick_h250r2_nday import TZ
MIN_TRAIN_DAYS=20
MIN_TRAIN_SAMPLES=30
MIN_TEST_DAYS=10

def evaluate(groups, *, now=None):
    now=now or datetime.now(TZ)
    # groups: unique market/code/anchor -> {(publication,target,observed,return)}.
    # Conflicting target dates or returns are excluded. Identical anchor outcomes across publication days use the latest publication.
    rows=[]; conflicts=0; unavailable=0
    for key,vals in groups.items():
        try:
            # R16: rows are already grouped by effective market/code/anchor.
            # A weekend/holiday publication may be mapped to that same verified
            # anchor. Deduplicate only identical target AND return, and use the
            # latest original publication and observation (no look-ahead).
            if not vals or len({(t,r) for p,t,o,r in vals})!=1:
                conflicts+=1;continue
            parsed=[]
            for pub,target,observed,ret in vals:
                if not all(isinstance(x,str) for x in (pub,target,observed)) or isinstance(ret,bool) or not isinstance(ret,(int,float)) or not isfinite(ret):raise ValueError()
                pd=date.fromisoformat(pub);td=date.fromisoformat(target)
                stamp=datetime.fromisoformat(observed)
                if stamp.tzinfo is None or stamp>now:raise ValueError()
                obs=stamp.astimezone(TZ).date()
                if not pd<td<=obs:raise ValueError()
                parsed.append((pd,td,stamp,float(ret)))
            rows.append((max(x[0] for x in parsed),parsed[0][1],max(x[2] for x in parsed).astimezone(TZ).date(),parsed[0][3]))
        except (ValueError,TypeError,OverflowError):unavailable+=1
    byday=defaultdict(list)
    for row in rows:byday[row[0]].append(row)
    def fit(past):
        daily=defaultdict(list)
        for pub,target,obs,ret in past:daily[pub].append(float(ret>0))
        if len(daily)<MIN_TRAIN_DAYS or len(past)<MIN_TRAIN_SAMPLES:return None
        # Beta(1,1) shrinkage over equal-day positive fractions.
        return (1+sum(mean(v) for v in daily.values()))/(2+len(daily))
    scores=[]
    for pub,group in sorted(byday.items()):
        past=[r for r in rows if r[0]<pub and r[2]<pub]
        p=fit(past)
        if p is None:continue
        y=[float(r[3]>0) for r in group]
        scores.append({'day':pub.isoformat(),'samples':len(y),'probability':round(p,6),
                       'brier':mean((p-x)**2 for x in y),'baseline_brier':.25})
    p=fit(rows)
    score=mean(x['brier'] for x in scores) if scores else None
    state='WAIT_TRAINING_EVIDENCE' if p is None else 'WAIT_WALK_FORWARD_EVIDENCE' if len(scores)<MIN_TEST_DAYS else 'SHADOW_BEATS_BASELINE' if score<.25 else 'SHADOW_NOT_BETTER'
    return {'version':'H259-R15','scope':'RESEARCH_SHADOW_ONLY_NO_PRODUCTION_WEIGHT','state':state,
            'valid_samples':len(rows),'publication_days':len(byday),'conflicts':conflicts,'invalid_observation':unavailable,
            'positive_probability':round(p,6) if p is not None else None,'walk_forward_days':len(scores),
            'walk_forward_brier':round(score,6) if score is not None else None,'baseline_brier':.25 if scores else None,
            'min_training_days':MIN_TRAIN_DAYS,'min_training_samples':MIN_TRAIN_SAMPLES,'min_test_days':MIN_TEST_DAYS,
            'daily':scores[-60:],'trade_authority_changed':False,
            'notice':'僅估計已推薦股票原價正報酬基準率；不是逐股預測、實際成交或因果歸因。保存觀測日須早於驗證發布日；同日不使用。'}
