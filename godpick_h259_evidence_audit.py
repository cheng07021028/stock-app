# -*- coding: utf-8 -*-
"""H259 evidence audit: independent, read-only calculations, never trade or model inputs.
Uses only revalidated immutable official receipts, never a cached warning as proof.
Known action events do not establish complete event coverage. ESB group identities
are not inferred; group-specific averages never become listed closes or fills.
"""
from collections import Counter, defaultdict
from pathlib import Path
from math import prod, isfinite
from datetime import datetime
from godpick_h250r2_nday import identity, months, positive, PERIODS, base_price
from godpick_h258r19_market_scope import scope_review, cross_transfer
from godpick_h258r27_evidence import verify_receipt as verify_esb, conversion_review
from godpick_h258r28_actions import verify_receipt as verify_action, review
from godpick_h250r10_recovery import GAP_FIELDS, queue_from_rows
from godpick_h250r7_tracking import parse, adjusted_proof_valid, _close_match
from godpick_h250r9_evidence import resolve
from godpick_h259_period import split, read_policy
from godpick_h258r22_reference_audit import excluded_from_learning

VERSION='H259_EVIDENCE_AUDIT_V1'


def load_evidence(root,a):
    root=Path(root).resolve(); action=defaultdict(dict); averages=defaultdict(dict); errors=Counter()
    for folder,verify,kind in [('actions_r28',verify_action,'action'),('esb_r27',verify_esb,'esb')]:
        for path in sorted((root/'data/h190'/folder).glob('*/*/*.json.gz')):
            try:
                if path.is_symlink() or not path.resolve().is_relative_to(root):raise ValueError('path')
                v=verify(path,a.cal.now); sha=path.name.split('.')[0]
                if kind=='action':
                    for e in v['events']:
                        action[v['market'],e['code']].setdefault((e['day'],e['kind'],e['before'],e['reference']),set()).add(sha)
                else:
                    for day,groups in v.get('average_rows',{}).items():
                        vals=tuple(tuple(g) for g in groups)
                        averages[v['code'],day].setdefault(vals,set()).add(sha)
            except (OSError,ValueError,KeyError,TypeError,AttributeError,OverflowError):errors[kind+'_invalid_receipts']+=1
    return action,averages,dict(errors)


def event_preview(row,a,ident,index):
    _,m,c,d=ident;end=a.latest
    if m not in ('TWSE','TPEX') or cross_transfer(ident,end) or d>=end:return {'state':'NOT_APPLICABLE_OR_NOT_DUE'}
    if d not in a.cal.dayset or end not in a.cal.dayset or any(x not in a.cal.cal for x in months(d,end)):return {'state':'CALENDAR_PENDING'}
    if c=='5371' and end>='2026-08-24':return {'state':'LIFECYCLE_PENDING'}
    q=a.quotes.get((m,c),{});other=a.quotes.get(('TPEX' if m=='TWSE' else 'TWSE',c),{});days=[x for x in a.cal.days if d<=x<=end]
    if any(not positive(q.get(x)) or x in other or not all(x in a.markets.get(k,{}) for k in ('TWSE','TPEX')) for x in days):return {'state':'QUOTE_PENDING'}
    base=base_price(row)
    if base is None or not _close_match(base,q[d]):return {'state':'REFERENCE_PENDING'}
    events=review(a,ident,index)
    if events['status']!='ACTION_EVENT_CORROBORATED':return {'state':'ACTION_EVIDENCE_PENDING','events':events['events']}
    factor=prod(e['reference']/e['before'] for e in events['events'])
    if not isfinite(factor) or not .001<=factor<=1000:return {'state':'ACTION_FACTOR_INVALID'}
    result=(q[end]/(base*factor)-1)*100
    if not isfinite(result):return {'state':'ACTION_FACTOR_INVALID'}
    return {'state':'KNOWN_EVENTS_PREVIEW_ONLY','start':d,'end':end,'base':base,'end_close':q[end], 'factor':factor,'price_return_pct':round(result,2),'events':events['events'],'basis':'KNOWN_REFERENCE_EVENTS_ONLY_NOT_COMPLETE_ADJUSTED_OR_TOTAL_RETURN'}


def esb_preview(a,ident,averages):
    _,m,c,d=ident
    def esb_scope(day):
        scope=scope_review(m,c,day,a)
        return bool(scope and scope['scope_status']=='EMERGING_SCOPE_REVIEW')
    if not esb_scope(d):return {'state':'NOT_ESB_ANCHOR'}
    if d not in a.cal.dayset:return {'state':'CALENDAR_PENDING'}
    def get(day):
        s=scope_review(m,c,day,a)
        if not s or s['scope_status']!='EMERGING_SCOPE_REVIEW':return None,'SCOPE_PENDING'
        values=averages.get((c,day),{})
        if len(values)!=1:return None,'AVERAGE_CONFLICT' if values else 'AVERAGE_PENDING'
        (groups,shas),=values.items()
        return (groups,sorted(shas)),''
    anchor,reason=get(d)
    if not anchor:return {'state':reason}
    result={}
    for n in PERIODS:
        days=a.cal.span(d,n)
        if not days or days[-1]>a.latest:result[str(n)]={'state':'NOT_DUE_OR_CALENDAR_PENDING'};continue
        if not all(esb_scope(day) for day in days):result[str(n)]={'state':'SCOPE_PENDING'};continue
        target,reason=get(days[-1])
        if not target:result[str(n)]={'state':reason};continue
        groups=[]
        for i,(start,end) in enumerate(zip(anchor[0],target[0]),1):
            if start[0]>0 and end[0]>0:
                groups.append({'group':i,'start_average':start[4],'end_average':end[4],'average_change_pct':round((end[4]/start[4]-1)*100,2)})
        result[str(n)]={'state':'AVERAGE_BENCHMARK_VERIFIED' if groups else 'NO_COMMON_POSITIVE_GROUP','target':days[-1],'groups':groups,'start_receipts':anchor[1],'target_receipts':target[1]}
    return {'state':'ESB_INDEPENDENT_BENCHMARK','anchor':d,'periods':result,'basis':'SAME_GROUP_AVERAGE_TO_AVERAGE_NOT_RECOMMENDATION_RETURN_OR_FILL'}


def audit(rows,a,root,policy,scope):
    selected,counts=split(rows,policy,scope); ids=Counter(str(x.get('record_id') or '').strip() for x in rows); action,averages,errors=load_evidence(root,a); out=[]; stats=Counter()
    for row in selected:
        rid=str(row.get('record_id') or '').strip();ident=identity(row,a.cal.now)
        entry={'record_id':rid,'publication':str(row.get('推薦日期','')),'code':str(row.get('股票代號',''))}
        if not ident or ids[rid]!=1:
            entry['state']='IDENTITY_REVIEW';stats[entry['state']]+=1;out.append(entry);continue
        diags=[parse(row.get(k)) for k in GAP_FIELDS];reasons=sorted({str(reason) for diag in diags for reason in (diag.get('reasons') or []) if isinstance(reason,str)})
        eff,_,state=resolve(row,a);eid=identity(eff,a.cal.now)
        entry['diagnostic_reasons']=reasons
        # Closed-day original reference conflict is never re-anchored for a preview.
        if state in ('CLOSED_REFERENCE_PRICE_UNCORROBORATED','AMBIGUOUS_OFFICIAL_MARKET','CLOSED_ANCHOR_QUOTE_PENDING'):
            entry['state']='ORIGINAL_REFERENCE_REVIEW';entry['adjusted_proof']='NOT_EVALUATED'
        else:
            entry['state']='REVIEWED';entry['esb']=esb_preview(a,ident,averages)
            if eid and state not in ('NOT_DUE','CALENDAR_GAP'):
                entry['adjusted_proof']='VERIFIED_EXISTING' if adjusted_proof_valid(eff,a,eid) else 'PENDING_OR_NOT_DUE'
                if entry['adjusted_proof']!='VERIFIED_EXISTING':entry['official_event_preview']=event_preview(eff,a,eid,action)
                v=conversion_review(eff,a,eid)
                if v:entry['lifecycle']=v
        # Review output is not an AI eligibility mask. No silent exclusions.
        entry['learning']='NOT_AUTHORIZED_BY_THIS_AUDIT'
        entry['existing_stale_reference_exclusion']=bool(excluded_from_learning(row))
        if entry['existing_stale_reference_exclusion']:stats['EXISTING_STALE_REFERENCE_EXCLUSION']+=1
        stats[entry['state']]+=1
        for k in ('esb','official_event_preview'):
            if k in entry:stats[entry[k]['state']]+=1
        if 'lifecycle' in entry:stats[entry['lifecycle']['status']]+=1
        out.append(entry)
    queue=queue_from_rows([row for row in selected if ids[str(row.get('record_id') or '').strip()]==1])
    # Existing persisted, deduplicated diagnostic targets; not a new scheduler.
    return {'version':VERSION,'diagnostic_only':True,'scope':scope,'start_date':policy['start_date'] if policy else '', 'official_day':a.latest,'observed_at':a.cal.now.isoformat(),'counts':counts,'stats':dict(stats),'receipt_errors':errors,'queue_count':len(queue),'queue':[{'market':m,'day':d,'code':c,'reason':reason} for m,d,c,reason in queue],'records':out}


def render_audit(st,policy,scope):
    """On-demand verified local evidence replay; no formal metric or policy write."""
    import json
    with st.expander('H259｜官方事件／興櫃／生命週期獨立證據驗收',expanded=False):
        st.caption('唯讀診斷：使用本機已核實官方存證；未還原的遠端證據可能仍待證。試算不改正式績效、AI樣本或分母。')
        if st.button('執行本範圍完整證據鑑識',key='_h259_evidence_audit_run'):
            st.session_state.pop('_h259_evidence_audit',None)
            try:
                import godpick_persistence_service as p
                import godpick_h241_github_records as h
                from godpick_h250r7_tracking import ROOT, load_archive
                rows,_,_=h.ensure()
                auth=p.records_authority_verification_h240()
                if not isinstance(rows,list) or auth.get('status')!='VERIFIED' or auth.get('count')!=len(rows) or read_policy(p)!=policy:raise ValueError('AUTHORITY_OR_PERIOD_PENDING')
                signature=p.records_authority_signature()
                result=audit(rows,load_archive(ROOT),ROOT,policy,scope)
                if read_policy(p)!=policy or p.records_authority_signature()!=signature:raise ValueError('AUTHORITY_OR_PERIOD_CHANGED')
                st.session_state['_h259_evidence_audit']=result
            except Exception as exc:st.error('證據鑑識未完成：'+type(exc).__name__)
        result=st.session_state.get('_h259_evidence_audit')
        if result and result['scope']==scope and result['start_date']==(policy['start_date'] if policy else ''):
            st.write({'官方日期':result['official_day'],'鑑識時間':result['observed_at'],'本範圍':result['counts']['PERIOD_SELECTED'],'精確缺口':result['queue_count'],**result['stats']})
            st.download_button('下載 H259 獨立證據鑑識 JSON',json.dumps(result,ensure_ascii=False,indent=2,allow_nan=False).encode(),file_name='H259_EvidenceAudit.json',mime='application/json',key='_h259_evidence_audit_dl')
