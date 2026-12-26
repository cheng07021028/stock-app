"""Separate real/legacy return, official raw research, and saved H103 simulation.
No raw candidate or simulated outcome is promoted to production execution weights.
No history, authority, recommendation, or schedule mutation.
"""
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from godpick_h250r2_nday import TZ, text, number, positive, PERIODS
from godpick_h258r22_reference_audit import excluded_from_learning

VERSION = 'H259-R10'
BOUNDS = {1:(-22,25),3:(-35,50),5:(-45,65),10:(-55,80),20:(-70,100)}

def yes(v):
    return text(v).lower() in ('true','1','1.0','yes','y','是','納入','已買進')

def day(v):
    try: return date.fromisoformat(text(v)[:10].replace('/','-'))
    except (ValueError, TypeError): return None

def first_day(row,keys):
    return next((d for k in keys if (d:=day(row.get(k))) is not None),None)

def modern(row):
    return any(text(row.get(k)) for k in ('H103決策快照','H103績效版本','是否納入可執行績效','進場觸發狀態','執行價可成交驗證','成交回報識別碼'))

def proxy(row):
    if any(k in text(row.get('績效資料來源')).lower() for k in ('proxy','代理','目前','最新價','即時')):return True
    vals=[v for n in PERIODS if (v:=number(row.get(f'推薦後{n}日%'))) is not None]
    return len(vals)>=3 and max(vals)-min(vals)<1e-9

def observed_day(row):
    # A persisted actual quote date takes priority over a job timestamp.
    return first_day(row,('績效行情日期','績效更新時間','追蹤更新時間','更新時間','最新更新時間','最後更新時間'))

def mature(start,end,n,now):
    if not start or not end or not start<end<=now.date():return False
    # Existing learning maturity policy: business-day lower bound, NOT a fresh
    # exchange calendar proof. Executable fields must also be receipt-bearing.
    return sum(is_session(start+timedelta(days=i)) for i in range(1,(end-start).days+1))>=n

def actual_return(row):
    v=number(row.get('實際報酬%'))
    if (yes(row.get('是否已實際買進')) or yes(row.get('是否已買進'))) and positive(row.get('實際買進價')) and positive(row.get('實際賣出價')) and v is not None and -80<=v<=200:
        return v
    return None

def outcome(row, horizons=(3,1), *, now=None, legacy=False):
    """Return (value, reason, horizon). Explicit no-trade never becomes a trade.
    Historical compatibility is opt-in; no official raw or H103 result is read here.
    """
    now=now or datetime.now(TZ)
    if excluded_from_learning(row):return None,'STALE_REFERENCE',None
    if text(row.get('資料來源')) in ('本輪推薦清單','最新推薦快照','godpick_recommend_list.json'):return None,'PROJECTION_EXCLUDED',None
    weight=text(row.get('是否納入權重校正'))
    if weight and not yes(weight):return None,'WEIGHT_EXCLUDED',None
    v=actual_return(row)
    if v is not None:return v,'USER_RECORDED_REALIZED',None
    if modern(row):
        if text(row.get('H103績效版本')) or text(row.get('H103決策快照')):return None,'H103_SIMULATION_ONLY',None
        if not yes(row.get('是否納入可執行績效')):return None,'NOT_EXECUTABLE',None
        if not yes(row.get('執行價可成交驗證')) or not text(row.get('成交回報識別碼')):return None,'FILL_RECEIPT_MISSING',None
        if any(k in text(row.get('績效資料來源')).lower() for k in ('proxy','代理','目前','最新價','即時')):return None,'EXECUTION_PROXY',None
        start=day(row.get('進場觸發日期')); end=observed_day(row)
        for n in horizons:
            v=number(row.get(f'可執行交易{n}日%')); low,high=BOUNDS[n]
            if v is not None and low<=v<=high and mature(start,end,n,now):return v,'RECEIPT_EXECUTION',n
        return None,'EXECUTION_HORIZON_PENDING',None
    if not legacy:return None,'LEGACY_NOT_HANDLED',None
    if proxy(row):return None,'LEGACY_PROXY',None
    start=first_day(row,('推薦日期','推薦日','建立時間'));end=observed_day(row)
    for n in horizons:
        low,high=BOUNDS[n]
        for k in (f'推薦後{n}日%',f'{n}日績效%'):
            v=number(row.get(k))
            if v is not None and low<=v<=high and mature(start,end,n,now):return v,'LEGACY_COMPATIBLE',n
    return None,'LEGACY_HORIZON_PENDING',None


def research_profile(rows, *, now=None):
    """Read-only cohort summary. Saved proof validation is not fresh archive audit.
    Fixed horizons are never pooled. Duplicate record identity or conflicting
    same market/code/day values cannot increase the sample count.
    H103 stored replay is reported separately, not independently revalidated.
    """
    from godpick_h250r9_evidence import saved_nday, effective_identity, decode
    from godpick_h103_decision_integrity import VERSION as H103_VERSION
    now=now or datetime.now(TZ)
    ids=Counter(text(r.get('record_id')) for r in rows if isinstance(r,dict))
    cohorts={n:defaultdict(set) for n in PERIODS}; proof_status={n:Counter() for n in PERIODS}; simulation=defaultdict(set); shadow=defaultdict(set); reasons=Counter(); dates=[]
    for row in rows:
        if not isinstance(row,dict): reasons['INVALID_ROW']+=1;continue
        d=day(row.get('推薦日期'))
        if d:dates.append(d.isoformat())
        rid=text(row.get('record_id'))
        if not rid or ids[rid]!=1:reasons['IDENTITY_PENDING']+=1;continue
        if excluded_from_learning(row):reasons['STALE_REFERENCE']+=1;continue
        if text(row.get('資料來源')) in ('本輪推薦清單','最新推薦快照','godpick_recommend_list.json'):reasons['PROJECTION_EXCLUDED']+=1;continue
        e=effective_identity(row,now)
        for n in PERIODS:
            try: v=saved_nday(row,n,now) if e else None
            except (ValueError,TypeError,KeyError,AttributeError,OverflowError):v=None
            if v is not None:
                cohorts[n][(e[1],e[2],e[3])].add(v);proof_status[n]['SAVED_PROOF_VALID']+=1
                if n==1:
                    proof=decode(row.get('H250R7_N日原價證據'))
                    entry=(proof.get('periods') or {}).get('1') or {}
                    shadow[(e[1],e[2],e[3])].add((d.isoformat() if d else '',text(entry.get('target')),text(proof.get('observed_at')),v))
            else:
                proof_status[n]['IDENTITY_PENDING' if not e else 'NO_SAVED_PROOF' if not text(row.get('H250R7_N日原價證據')) else 'PROOF_PENDING_OR_INVALID']+=1
        if text(row.get('H103績效版本'))==H103_VERSION:
            target=day(row.get('H99目標交易日')); ret=number(row.get('H103T1成本後報酬%')); result=text(row.get('H103T1結果'))
            trigger=day(row.get('進場觸發日期'))
            if (d and target and d<target<=now.date() and trigger==target and yes(row.get('H103執行學習可用')) and text(row.get('H103路徑歧義')).lower() in ('false','0','0.0','no','否') and result in ('WIN','LOSS','FLAT') and ret is not None and -80<=ret<=200 and result==('WIN' if ret>0 else 'LOSS' if ret<0 else 'FLAT') and text(row.get('H103決策快照'))):
                simulation[(text(row.get('市場別')),text(row.get('股票代號')),target.isoformat())].add(ret)
            else:reasons['H103_PENDING_OR_AMBIGUOUS']+=1
    def stats(groups):
        values=[next(iter(v)) for v in groups.values() if len(v)==1]
        return {'samples':len(values),'conflicts':sum(len(v)!=1 for v in groups.values()),'mean_pct':round(sum(values)/len(values),3) if values else None,'positive_rate_pct':round(100*sum(v>0 for v in values)/len(values),2) if values else None}
    from godpick_h259r12_research_audit import day_cohorts
    day_study={'version':'H259-R12','scope':'DESCRIPTIVE_ONLY_NO_PRODUCTION_WEIGHT','official_raw_by_horizon':{str(n):day_cohorts(cohorts[n]) for n in PERIODS},'stored_h103_t1':day_cohorts(simulation)}
    from godpick_h259r15_shadow_baseline import evaluate
    return {'shadow_baseline':evaluate(shadow,now=now),'independent_day_study':day_study,'version':VERSION,'scope':'RESEARCH_ONLY_NO_PRODUCTION_WEIGHT','raw_basis':'SAVED_OFFICIAL_RAW_PROOF_NOT_ADJUSTED_OR_EXECUTED','simulation_basis':'STORED_H103_REPLAY_NOT_BROKER_FILL_NOT_FRESHLY_REPLAYED','authority_input_count':len(rows),'first_record_day':min(dates) if dates else None,'last_record_day':max(dates) if dates else None,'official_raw_by_horizon':{str(n):{**stats(cohorts[n]),'proof_row_status':dict(proof_status[n])} for n in PERIODS},'stored_h103_t1':stats(simulation),'exclusions':dict(reasons)}
