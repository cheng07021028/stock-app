# -*- coding: utf-8 -*-
"""R10 historical diagnostics and bounded, durable adjusted evidence repair.
No identity mutation, no new records, no trade authorization. Metadata is written
with the existing H241 exact-ID CAS, never to a parallel recommendation store.
"""
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
import re, time, hashlib, json
from bisect import bisect_left

VERSION='H250R10_DIAGNOSTIC_V1'
ATTEMPT='H250R10_還原查詢履歷'
GAP_FIELDS=('H250R10_原價缺口','H250R10_N日缺口','H250R10_觸價缺口')
FIELDS=(*GAP_FIELDS,ATTEMPT)


def gap_days(a,ident,kind):
    import godpick_h250r7_tracking as r
    from godpick_h258r19_market_scope import routed_archive, route_market
    a=routed_archive(a,ident)
    _,m,c,d=ident
    if d not in a.cal.dayset:return []
    if kind==r.TASKS[0]: days=[d,a.latest]
    elif kind==r.TASKS[1]: days=max((a.cal.span(d,n) or [] for n in r.PERIODS),key=len,default=[])
    else: days=[d,*[x for x in a.cal.days if d<x<=a.latest]]
    return [{'market':route_market(m,c,x),'code':c,'day':x,'reason':'STOCK_QUOTE_MISSING' if x in a.markets.get(route_market(m,c,x),{}) else 'MARKET_PARTITION_MISSING'}
            for x in sorted(set(days)) if x not in a.bars.get((m,c),{})]



def anchor_gaps(a,ident):
    """Closed-day anchor recovery needs BOTH official markets, never a guessed date."""
    _,_,c,d=ident
    i=bisect_left(a.cal.days,d)
    if not i or d>a.latest or d[:7] not in a.cal.cal:return []
    anchor=a.cal.days[i-1]
    from godpick_h250r2_nday import months
    if any(m not in a.cal.cal for m in months(anchor,d)):return []
    return [{'market':m,'code':c,'day':anchor,'reason':'MARKET_PARTITION_MISSING' if anchor not in a.markets.get(m,{}) else 'STOCK_QUOTE_MISSING'}
            for m in ('TWSE','TPEX') if anchor not in a.markets.get(m,{}) or anchor not in a.bars.get((m,c),{})]


def period_audit(row,a,ident):
    """Fresh per-period evidence classification, not a legacy formula-only check."""
    import godpick_h250r7_tracking as r
    from godpick_h250r2_nday import proof, verified_value
    from godpick_h258r19_market_scope import routed_archive
    a=routed_archive(a,ident)
    _,m,c,d=ident; q=a.quotes.get((m,c),{});base=a.base(row,ident)
    src=dict(row,**{k:row.get(raw) for k,raw in zip(r.COLS,r.N_COLS)})
    src[r.PROOF]=row.get(r.NPROOF);p=proof(src,a.cal.now)
    out={}
    for n in r.PERIODS:
        ds=a.cal.span(d,n)
        if not ds:state=a.cal.reason(d)
        elif not r.positive(base):state='BASE_PENDING'
        elif any(not r.positive(q.get(x)) for x in ds):state='QUOTE_PENDING'
        else:
            entry=p.get('periods',{}).get(str(n),{})
            valid=(isinstance(entry,dict) and p.get('base')==base and entry.get('target')==ds[-1]
                   and entry.get('close')==q[ds[-1]] and verified_value(src,n,a.cal.now) is not None)
            state='VERIFIED' if valid else 'PROOF_PENDING'
        out[str(n)]=state
    return out

def prior_attempt(row,ident,now):
    import godpick_h250r7_tracking as r
    p=r.parse(row.get(ATTEMPT))
    try:
        if p.get('version')!=VERSION or tuple(p['identity'])!=ident:return None
        t=datetime.fromisoformat(p['at'])
        if t.tzinfo is None or t>now:return None
        return t,p.get('status'),p.get('day')
    except (KeyError,ValueError,TypeError):return None


def proof_reason(row,a,ident):
    import godpick_h250r7_tracking as r
    p=r.parse(row.get(r.ADJ_PROOF))
    if not p:return 'ADJUSTED_NO_PROOF'
    if not isinstance(p.get('identity'),list) or tuple(p['identity'])!=ident:return 'ADJUSTED_IDENTITY_CHANGED'
    if p.get('day')!=a.latest:return 'ADJUSTED_OLD_DAY'
    return 'ADJUSTED_INVALID_PROOF'


def event_fingerprint(review):
    """Economic event identity, independent of receipt retrieval timestamp.
    Only fully corroborated events can trigger a one-time early retry.
    """
    if not isinstance(review,dict) or review.get('status')!='ACTION_EVENT_CORROBORATED':return ''
    events=review.get('events') or []
    if not events or any(e.get('status')!='ACTION_EVENT_CORROBORATED' for e in events):return ''
    keys=('day','kind','before','reference','prior_day','prior_official_close','event_official_close')
    payload=[{k:e[k] for k in keys} for e in events if all(k in e for k in keys)]
    if len(payload)!=len(events):return ''
    return hashlib.sha256(json.dumps(sorted(payload,key=lambda e:e['day']),sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()).hexdigest()


def plan(rows,a,kind,limit,cfg,fetch=None,*,fallback_fetch=None):
    import godpick_h250r7_tracking as r
    from godpick_h250r9_evidence import resolve, MAP, encode
    from godpick_h258r19_market_scope import cross_transfer, scope_review, endpoint_review
    from godpick_h258r27_evidence import conversion_review, scaled_delta, NORMALIZED
    full=cfg.get('h258r17_full_scan') is True
    r22=full and cfg.get('h258r22_reprobe') is True
    r27=cfg.get('h258r27_evidence') is True
    action_index=cfg.get('_h258r28_index')
    r30=cfg.get('h258r30_reconcile') is True
    from godpick_h258r30_reconcile import delta as event_delta, VERSION as EVENT_SCALE
    from godpick_h258r28_actions import review as action_review
    if fallback_fetch is None and fetch is None and r22:
        fallback_fetch=lambda *args:r.fetch_adjusted(*args,host='query2.finance.yahoo.com')
    fetch=fetch or r.fetch_adjusted
    # Reuse the verified R9 raw calculations. R10 owns only adjusted query
    # scheduling and a separate diagnostic record. Do not call provider twice.
    changes,st,g=r.build_extended_plan(rows,a,kind,max(len(rows),limit),dict(cfg,adjusted_max_symbols=0))
    stats=Counter(st);gaps=Counter(g);ids=Counter(r.text(x.get('record_id')) for x in rows)
    diags={};metadata={};groups=defaultdict(list);eligible_keys=[];mappings={};migration=set();event_retries=set();resolved_ids=set()
    idx=r.TASKS.index(kind);field=GAP_FIELDS[idx];now=a.cal.now
    from godpick_h258r22_reference_audit import cohorts
    stale_cohorts=cohorts(rows,a)
    if idx==0:
        stats.update(cfg.get('_h258r28_stats') or {})
        for k in ('ADJUSTED_PENDING','ADJUSTED_PROVIDER_DEFERRED','ADJUSTED_SYMBOLS_ATTEMPTED','ADJUSTED_CORROBORATED','PAGE08_CURRENT_REUSED'):
            stats.pop(k,None)
    for row in rows:
        rid=r.text(row.get('record_id'));ident=r.identity(row,now)
        if not rid or ids[rid]!=1:continue  # no patch for ambiguous IDs
        diag={'version':VERSION,'audit_revision':'R13','state':'READY','reasons':[],'missing':[]};diags[rid]=(row,diag)
        if not ident:
            diag.update(state='IDENTITY_PENDING',reasons=r.identity_reasons(row,now,ids));continue
        eff,mapping,state=resolve(row,a);eid=r.identity(eff,now)
        mappings[rid]=mapping
        if state in ('AMBIGUOUS_OFFICIAL_MARKET','CLOSED_REFERENCE_PRICE_UNCORROBORATED','CLOSED_ANCHOR_QUOTE_PENDING','NOT_DUE'):
            diag.update(state='NOT_DUE' if state=='NOT_DUE' else 'QUOTE_PENDING',reasons=[state])
            if state=='CLOSED_ANCHOR_QUOTE_PENDING':diag['missing']=anchor_gaps(a,ident)
            if state=='CLOSED_REFERENCE_PRICE_UNCORROBORATED':
                i=bisect_left(a.cal.days,ident[3])
                if i:
                    anchor=a.cal.days[i-1]
                    diag['reference_review']={'anchor_day':anchor,'reference':r.base_price(row),
                        'official_closes':{m:a.quotes.get((m,ident[2]),{}).get(anchor) for m in ('TWSE','TPEX')}}
                    if rid in stale_cohorts:
                        diag['reference_review']['stale_cohort']=stale_cohorts[rid]
                        stats['STALE_REFERENCE_COHORT']+=1
            continue
        _,state,legacy=(r.current_delta,r.nday_delta,r.hits_delta)[idx](eff,a,eid)
        diag['state']=state
        if state in ('CALENDAR_GAP','QUOTE_PENDING','BASE_PENDING'):
            diag['reasons']=[r.gap_reason(a,eid,kind)];diag['missing']=gap_days(a,eid,kind)
            if eid[3] not in a.cal.dayset:diag['missing']=anchor_gaps(a,ident)
            if state=='BASE_PENDING':diag['reasons'].insert(0,'BASE_PENDING')
        elif state!='READY':diag['reasons']=[state]
        if idx==0:
            lifecycle=conversion_review(eff,a,eid)
            if lifecycle:
                diag['lifecycle_valuation']=lifecycle
                stats[lifecycle['status']]+=1
        if idx==1:
            diag['periods']=period_audit(dict(eff,**changes.get(rid,{})),a,eid)
        if idx or state!='READY':continue
        if r.adjusted_proof_valid(eff,a,eid):
            stats['ADJUSTED_CORROBORATED']+=1;diag['adjusted']='VERIFIED';diag.pop('raw_endpoint_review',None);diag.pop('alternate_endpoint_review',None);diag.pop('alternate_attempt_reason',None);continue
        reason=proof_reason(eff,a,eid);stats[reason]+=1
        old_day=r.parse(eff.get(r.ADJ_PROOF)).get('day')
        if reason=='ADJUSTED_OLD_DAY' and isinstance(old_day,str) and r.adjusted_proof_valid(eff,a,eid,asof=old_day):
            stats['ADJUSTED_HISTORICAL_VERIFIED']+=1
            diag['prior_verified_day']=old_day
        if legacy:stats['PAGE08_CURRENT_REUSED']+=1 # legacy label is not a strict adjusted proof
        diag['adjusted']=reason
        if action_index is not None:
            event_review=action_review(a,eid,action_index)
            if event_review['events']:
                diag['corporate_action_review']=event_review
                stats[event_review['status']]+=1
        if cross_transfer(eid,a.latest) and not r27:
            diag['adjusted']='CROSS_MARKET_ADJUSTMENT_REVIEW'
            stats['ADJUSTED_CROSS_MARKET_REVIEW']+=1
            continue
        prev=prior_attempt(row,eid,now)
        if prev and isinstance(prev[1],str) and re.fullmatch(r'[A-Z0-9_]{1,70}',prev[1]):
            diag['previous_attempt_reason']=prev[1]
        # Keep the last numeric endpoint comparison during cooldown.
        old=r.parse(row.get(field))
        if prev and prev[1]=='OFFICIAL_RAW_MISMATCH' and isinstance(old.get('raw_endpoint_review'),dict):
            diag['raw_endpoint_review']=old['raw_endpoint_review']
        if prev and isinstance(old.get('alternate_endpoint_review'),dict):diag['alternate_endpoint_review']=old['alternate_endpoint_review']
        if prev and isinstance(old.get('alternate_attempt_reason'),str):diag['alternate_attempt_reason']=old['alternate_attempt_reason']
        # R19 added numeric endpoint diagnosis, but existing R17 attempts had
        # no numbers and were still held by the old six-hour cooldown. Reprobe
        # once per old uninstrumented attempt, NOT on every manual click.
        prior_doc=r.parse(row.get(ATTEMPT))
        old_review=old.get('raw_endpoint_review')
        old_review=old_review if isinstance(old_review,dict) else {}
        if (r22 and prev and prev[1]=='OFFICIAL_RAW_MISMATCH' and
                prior_doc.get('probe_revision') not in ('R22','R27','R30') and
                not all(isinstance(old_review.get(k),dict) and
                        'official_close' in old_review[k] and
                        'provider_raw' in old_review[k] for k in ('start','end'))):
            migration.add(rid)
        if r27 and prev and prev[1]=='OFFICIAL_RAW_MISMATCH' and prior_doc.get('probe_revision') not in ('R27','R30'):
            migration.add(rid)
        if r30 and prev and prev[1] in ('OFFICIAL_RAW_MISMATCH','ACTION_RECEIPT_UNVERIFIED'):
            # Compare against evidence actually used by the last attempt, not
            # the diagnostic snapshot (which can be persisted while deferred).
            fingerprint=event_fingerprint(diag.get('corporate_action_review'))
            if fingerprint and fingerprint!=prior_doc.get('event_fingerprint'):
                migration.add(rid);event_retries.add(rid)
            if isinstance(prev[2],str) and prev[2]<a.latest:migration.add(rid)
        groups[('TWSE',eid[2]) if r27 and cross_transfer(eid,a.latest) else eid[1:3]].append((rid,row,eff,eid,prev))
    # Fair across runs: unattempted first, then oldest eligible. A symbol with
    # any unattempted endpoint is eligible; do not requery solely because a
    # former batch failed 20 minutes ago. A failed attempt is not evidence.
    from godpick_h258r34_retry import eligible, next_due
    local_manual=cfg.get('_h258r31_page_local') is True
    retry_times=[]
    for key,items in groups.items():
        # A successful prior session must not impose its cooldown on a new session.
        # Failed queries retain their existing cooldown, including across dates.
        due=[x for x in items if x[0] in migration or x[4] is None or eligible('adjusted',x[4][1],x[4][0],now,manual=local_manual) or (x[4][1]=='ADJUSTED_CORROBORATED' and isinstance(x[4][2],str) and x[4][2]<a.latest)]
        if due:
            rank=(0 if any(x[0] in event_retries for x in due) else 1,min((x[4][0].isoformat() if x[4] else '') for x in due))
            eligible_keys.append((rank,key,due))
        due_ids={x[0] for x in due}
        for x in items:
            if x[0] not in due_ids:
                stats['ADJUSTED_COOLDOWN']+=1;diags[x[0]][1]['adjusted']='COOLDOWN'
                end=next_due('adjusted',x[4][1],x[4][0],now,manual=local_manual)
                if end is not None:retry_times.append(end)
    # Full manual scan gets a bounded multi-wave envelope, not an unlimited retry.
    cap=max(0,min(int(cfg.get('adjusted_max_symbols',768 if full else 128)),768 if full else 256))
    if idx==0:
        stats['ADJUSTED_SYMBOL_CAP']=cap
        stats['ADJUSTED_NEXT_RETRY_EPOCH']=int(min(retry_times).timestamp()) if retry_times else 0
        stats['ADJUSTED_SYMBOLS_ELIGIBLE']=len(eligible_keys)
        stats['ADJUSTED_EVENT_RETRY_ELIGIBLE']=len(event_retries)
    query_seconds=max(1,min(int(cfg.get('adjusted_query_seconds',360 if full else 90)),360 if full else 180))
    eligible_keys.sort(key=lambda x:(x[0],x[1]));chosen=[];results={};reserved=set()
    # Reserve at most limit unique record slots BEFORE network I/O. Raw
    # changes for other rows retain half the budget when both queues have work.
    # A queried endpoint's attempt must be in the same CAS patch as its result.
    budget=limit if not changes or limit==1 else max(1,limit//2)
    for rank,key,due in eligible_keys:
        if len(chosen)>=cap or not budget:break
        # A selected symbol can also corroborate other pending endpoints for that
        # same symbol without another network request. Never bypass cooldown
        # merely to select a symbol. Prioritize due records before reuse.
        due=sorted(due,key=lambda x:(x[0] not in event_retries,x[4][0] if x[4] else datetime.min.replace(tzinfo=now.tzinfo),x[0]))
        if full:
            due_ids={x[0] for x in due}
            due += sorted((x for x in groups[key] if x[0] not in due_ids),key=lambda x:x[0])
        due=due[:budget]
        if not due:continue
        chosen.append((rank,key,due));reserved.update(x[0] for x in due);budget-=len(due)
    def check(row,eid,provider):
        if r27 and cross_transfer(eid,a.latest):return scaled_delta(row,a,eid,provider)
        delta,reason=r.adjusted_delta(row,a,eid,provider)
        if r27 and reason=='OFFICIAL_RAW_MISMATCH':
            delta,reason=scaled_delta(row,a,eid,provider)
            if not delta and r30 and action_index is not None:
                delta,reason=event_delta(row,a,eid,provider,action_index)
        return delta,reason

    def probe(key, due, deadline):
        start=min(x[3][3] for x in due)
        primary=fetch(*key,start,a.latest)
        alternate=None; alternate_reason=''
        # Query a second chart host only when primary endpoints fail exact
        # exchange corroboration. Same provider, not independent price proof.
        # The alternate must independently pass the unchanged official gate.
        if r22 and fallback_fetch is not None and time.monotonic()<deadline and any(
            check(x[2],x[3],primary)[1] in ('OFFICIAL_RAW_MISMATCH','PROVIDER_ENDPOINT_MISSING') for x in due):
            try:alternate=fallback_fetch(*key,start,a.latest);alternate_reason='RETURNED'
            except Exception as exc:
                msg=str(exc);alternate_reason=msg if isinstance(exc,ValueError) and re.fullmatch(r'[A-Z0-9_]{1,70}',msg) else 'PROVIDER_ERROR'
        return primary,alternate,alternate_reason
    if chosen:
        # Cooperative wall budget: finish an already started read-only wave.
        deadline=time.monotonic()+query_seconds
        # Issue only one wave at a time. A rate-limit response stops new waves
        # and preserves the untouched symbols for a later scheduled execution.
        with ThreadPoolExecutor(max_workers=min(8,len(chosen))) as ex:
            for start in range(0,len(chosen),8):
                if start and time.monotonic()>=deadline:
                    stats['ADJUSTED_QUERY_BUDGET_REACHED']=1;break
                wave=chosen[start:start+8]
                fs={ex.submit(probe,key,due,deadline):key for _,key,due in wave}
                for f in as_completed(fs):
                    try:
                        primary,alternate,alternate_reason=f.result()
                        results[fs[f]]=(primary,'',alternate,alternate_reason)
                        if alternate_reason:
                            stats['ADJUSTED_ALTERNATE_QUERIES']+=1
                            if alternate_reason=='HTTP_429':gaps['ADJUSTED_FETCH_HTTP_429']+=1
                    except Exception as exc:
                        s=str(exc);reason=s if isinstance(exc,ValueError) and re.fullmatch(r'[A-Z0-9_]{1,70}',s) else 'PROVIDER_ERROR'
                        results[fs[f]]=(None,reason,None,'');gaps['ADJUSTED_FETCH_'+reason]+=1
                if gaps.get('ADJUSTED_FETCH_HTTP_429',0):
                    stats['ADJUSTED_RATE_LIMITED']=1;break
    stats['ADJUSTED_SYMBOLS_ATTEMPTED']=len(results) if idx==0 else 0
    if idx==0:
        stats['ADJUSTED_SYMBOLS_SELECTED']=len(chosen)
        stats['ADJUSTED_SYMBOLS_DEFERRED']=max(0,len(eligible_keys)-len(results))
        stats['ADJUSTED_QUERY_SECONDS']=query_seconds
    selected_items={key:due for _,key,due in chosen}
    for _,key,due in eligible_keys:
        selected=selected_items.get(key,[])
        due_ids={x[0] for x in due}
        # Preserve all unselected due rows as queued; cooled rows may only be
        # processed when their own symbol was fetched in this wave.
        for rid,row,eff,eid,prev in [*due,*(x for x in selected if x[0] not in due_ids and key in results)]:
            diag=diags[rid][1]
            if key not in results or rid not in reserved:
                stats['ADJUSTED_PROVIDER_DEFERRED']+=1;diag['adjusted']='QUEUED';continue
            provider,reason,alternate,alternate_reason=results[key];delta={}
            if provider is not None:
                delta,reason=check(eff,eid,provider)
            if alternate is not None and not delta:
                alt_delta,alt_reason=check(eff,eid,alternate)
                if alt_delta:
                    delta,reason=alt_delta,alt_reason
                    stats['ADJUSTED_ALTERNATE_VERIFIED']+=1
                else:
                    diag['alternate_endpoint_review']=endpoint_review(a,eid,alternate)
                    diag['alternate_attempt_reason']=alt_reason
            elif alternate_reason and not delta:
                diag['alternate_attempt_reason']=alternate_reason
            if rid not in due_ids:
                # Reuse a successful response only; a failed shared response
                # must not extend another record's cooldown.
                if not delta:continue
                stats['ADJUSTED_SHARED_REUSED']+=1
                stats['ADJUSTED_COOLDOWN']-=1
            fingerprint=event_fingerprint(diag.get('corporate_action_review')) if r30 else ''
            if rid in event_retries:stats['ADJUSTED_EVENT_RETRY_ATTEMPTED']+=1
            attempt=r.compact({'event_fingerprint':fingerprint,'version':VERSION,'identity':eid,'day':a.latest,'at':now.isoformat(),'status':reason,**({'probe_revision':'R30' if r30 else 'R27' if r27 else 'R22'} if r22 or r27 else {})})
            if rid in migration:stats['ADJUSTED_LEGACY_REPROBED']+=1
            metadata.setdefault(rid,{})[ATTEMPT]=attempt
            if delta:
                changes.setdefault(rid,{}).update(delta)
                if mappings[rid]:changes[rid][MAP]=encode(mappings[rid])
                elif r.text(row.get(MAP)):changes[rid][MAP]=''
                stats['ADJUSTED_CORROBORATED']+=1;diag['adjusted']='VERIFIED';diag.pop('raw_endpoint_review',None);diag.pop('alternate_endpoint_review',None);diag.pop('alternate_attempt_reason',None)
                if r.parse(delta.get(r.ADJ_PROOF)).get('version')==NORMALIZED:stats['ADJUSTED_CONSTANT_SCALE_VERIFIED']+=1
                if r.parse(delta.get(r.ADJ_PROOF)).get('version')==EVENT_SCALE:stats['ADJUSTED_EVENT_SCALE_VERIFIED']+=1
            else:
                stats['ADJUSTED_ATTEMPT_FAILED']+=1;diag['adjusted']=reason;diag['previous_attempt_reason']=reason;gaps[reason]+=1
                if reason=='OFFICIAL_RAW_MISMATCH' and provider is not None:diag['raw_endpoint_review']=endpoint_review(a,eid,provider)
    if idx==0:
        stats['ADJUSTED_PENDING']=sum(1 for _,d in diags.values() if d.get('adjusted') not in (None,'VERIFIED'))
        if full:stats['ADJUSTED_FULL_SCAN']=1
    # Keep per-target source classifications in the existing protected diagnostic
    # field. This is source review only, not price evidence.
    reviews=cfg.get('_h258r17_source_reviews') or {}
    for rid,(row,diag) in diags.items():
        if diag.get('missing'):
            old=r.parse(row.get(field))
            prior={(x.get('market'),x.get('day'),x.get('code')):x for x in (old.get('source_review') or []) if isinstance(x,dict)}
            available=[]
            for item in diag['missing']:
                k=(item['market'],item['day'],item['code'])
                scope=scope_review(k[0],k[2],k[1],a)
                v=dict(prior.get(k,{}));incoming=reviews.get(k,{})
                for prefix in ('daily','monthly'):
                    if prefix+'_status' in incoming:
                        for name in (prefix+'_activity',prefix+'_report_sha256'):v.pop(name,None)
                v.update(incoming)
                if v:
                    from godpick_h260_r19_evidence import source_state
                    v['h260r19_source_state']=source_state(v,a.cal.now)
                if 'esb_status' in reviews.get(k,{}) and v.get('esb_status')!='ESB_LAST_TRADE_VERIFIED_SEPARATE_SCOPE':
                    for name in ('esb_last','esb_high','esb_low','esb_volume','esb_receipts'):v.pop(name,None)
                if 'esb_status' in reviews.get(k,{}) and v.get('esb_status')!='ESB_AVERAGE_VERIFIED_SEPARATE_SCOPE':
                    for name in ('esb_average_groups','esb_average_receipts'):v.pop(name,None)
                if scope:v.update(market=k[0],day=k[1],code=k[2],**scope)
                else:
                    for key in ('scope_status','scope_source','successor','target_market'):v.pop(key,None)
                if v:available.append(v)
            if available:
                diag['source_review']=available
                if all(x.get('h260r19_source_state')=='DUAL_REPORT_ZERO_ACTIVITY_NO_PRICE' for x in available) and len(available)==len(diag['missing']):
                    stats['R19_DUAL_ZERO_NO_PRICE']+=1
                elif any(x.get('h260r19_source_state')=='MONTHLY_ZERO_DAILY_UNPROVEN' for x in available):
                    stats['R19_ZERO_ACTIVITY_REVIEW']+=1
            if any(x.get('scope_status') for x in available):stats['MARKET_SCOPE_REVIEW']+=1
    # R22: only N-day/hits, where ALL absent sessions have exact dual-report
    # historical evidence. Keep QUOTE_PENDING inside the diagnostic/periods
    # so existing saved_nday and training guards cannot treat it as a metric.
    if idx in (1,2):
        from godpick_h260_r19_evidence import reviewed_historical_zero
        for rid,(row,diag) in diags.items():
            if diag.get('state')!='QUOTE_PENDING' or not diag.get('missing') or any(x.get('reason')!='STOCK_QUOTE_MISSING' for x in diag['missing']):continue
            eff,_,why=resolve(row,a);eid=r.identity(eff,now)
            if why or not eid or not r.positive(a.base(eff,eid)):continue
            days=[x['day'] for x in diag['missing']]
            # The earlier source merge is keyed by identity; do not let it
            # collapse conflicting duplicate old receipts into a valid one.
            old_reviews=r.parse(row.get(field)).get('source_review')
            old_keys=[(v.get('market'),v.get('day'),v.get('code')) for v in old_reviews if isinstance(v,dict)] if isinstance(old_reviews,list) else []
            if any(old_keys.count(k)>1 for k in {(x['market'],x['day'],x['code']) for x in diag['missing']}):continue
            if not reviewed_historical_zero(a,eid,days,diag.get('source_review'),now):continue
            if idx==1:
                periods=diag.get('periods') or {}
                mature=[str(n) for n in r.PERIODS if a.cal.span(eid[3],n)]
                if not mature or any(periods.get(n) not in ('VERIFIED','QUOTE_PENDING') for n in mature):continue
                # Do not silently settle a conflict with a previously saved
                # price proof for the now-missing horizon.
                entries=r.parse(row.get(r.NPROOF)).get('periods') or {}
                if not isinstance(entries,dict) or any(periods.get(n)=='QUOTE_PENDING' and n in entries for n in mature):continue
            else:
                previous_hit=r.parse(row.get(r.HIT_PROOF))
                if previous_hit and (not isinstance(previous_hit.get('last'),str) or previous_hit['last']>=min(days)):continue
            diag['review_outcome']='HISTORICAL_ZERO_NO_PRICE_REVIEWED'
            diag['reviewed_no_price_days']=sorted(set(days))
            resolved_ids.add(rid)
            if stats['QUOTE_PENDING']>0:
                stats['QUOTE_PENDING']-=1;stats['R22_REVIEWED_NO_PRICE']+=1
                for reason in diag.get('reasons',[]):
                    if gaps[reason]>0:gaps[reason]-=1
    # Distinguish the full unresolved record population from network targets.
    for rid,(_,diag) in diags.items():
        if diag['state']=='QUOTE_PENDING' and rid not in resolved_ids:
            reasons=diag.get('reasons',[])
            if 'CLOSED_REFERENCE_PRICE_UNCORROBORATED' in reasons:stats['QUOTE_REFERENCE_CONFLICT']+=1
            elif any(v.get('scope_status') for v in diag.get('source_review',[])):stats['QUOTE_SCOPE_REVIEW']+=1
            else:stats['QUOTE_OTHER_PENDING']+=1
    # Stable diagnosis: no timestamp churn for unchanged historical gaps.
    for rid,(row,diag) in diags.items():
        value=r.compact(diag)
        if row.get(field)!=value:metadata.setdefault(rid,{})[field]=value
    metric_ids=set(changes)
    attempted=[rid for rid in metadata if ATTEMPT in metadata[rid]]
    all_ids=list(dict.fromkeys(attempted+list(changes)+list(metadata)))
    stats['ADJUSTED_ATTEMPTS_PLANNED']=len(attempted)
    selected=all_ids[:limit];patches={rid:dict(changes.get(rid,{}),**metadata.get(rid,{})) for rid in selected}
    stats['METRICS_PLANNED']=sum(rid in metric_ids for rid in selected)
    stats['DIAGNOSTICS_PLANNED']=sum(rid in metadata for rid in selected)
    stats['DEFERRED']=len(all_ids)-len(selected)
    return patches,dict(stats),dict(gaps)


def live_gap_items(rows,a,kind=None):
    """Exact current official quote deficits across all three trackers.

    Never use guessed dates/markets or the old diagnostic queue as authority.
    Closed reference mismatches and ambiguous identities remain audit items,
    not requests to substitute prices.
    """
    import godpick_h250r7_tracking as r
    from godpick_h250r9_evidence import resolve
    ids=Counter(r.text(row.get('record_id')) for row in rows);out=set()
    for row in rows:
        ident=r.identity(row,a.cal.now)
        if not ident or ids[ident[0]]!=1:continue
        eff,_,state=resolve(row,a)
        if state in ('CLOSED_REFERENCE_PRICE_UNCORROBORATED','AMBIGUOUS_OFFICIAL_MARKET','NOT_DUE'):continue
        if state=='CLOSED_ANCHOR_QUOTE_PENDING':
            items=anchor_gaps(a,ident)
        elif state=='CALENDAR_GAP':continue
        else:
            eid=r.identity(eff,a.cal.now)
            if not eid:continue
            items=[x for task_kind in ((kind,) if kind is not None else r.TASKS) for x in gap_days(a,eid,task_kind)]
        for x in items:out.add((x['market'],x['day'],x['code'],x['reason']))
    return [dict(market=m,day=d,code=c,reason=reason) for m,d,c,reason in sorted(out)]


def diagnostics_table(df):
    import pandas as pd
    import godpick_h250r7_tracking as r
    out=[];rows=df.to_dict('records');ids=Counter(r.text(row.get('record_id')) for row in rows)
    for field,label in zip(GAP_FIELDS,('推薦後績效','正式N日績效','隔日命中')):
        counts=Counter();adjusted=Counter();scope_rows=0;reference_rows=0;raw_conflicts=0;reviewed_rows=0
        for row in rows:
            rid=r.text(row.get('record_id'))
            if not rid or ids[rid]!=1:
                counts['IDENTITY_PENDING']+=1;continue
            doc=r.parse(row.get(field))
            state=doc.get('state') if doc.get('version')==VERSION else None
            counts[state if isinstance(state,str) else 'NOT_AUDITED']+=1
            if doc.get('version')==VERSION:
                reviewed_rows+=int(doc.get('review_outcome')=='HISTORICAL_ZERO_NO_PRICE_REVIEWED' and state=='QUOTE_PENDING')
                scope_rows+=int(any(isinstance(v,dict) and v.get('scope_status') for v in (doc.get('source_review') or [])))
                reference_rows+=int('CLOSED_REFERENCE_PRICE_UNCORROBORATED' in (doc.get('reasons') or []))
                raw_conflicts+=int(doc.get('adjusted')=='OFFICIAL_RAW_MISMATCH' or (doc.get('adjusted')=='COOLDOWN' and doc.get('previous_attempt_reason')=='OFFICIAL_RAW_MISMATCH'))
            adj=doc.get('adjusted') if doc.get('version')==VERSION else None
            if field==GAP_FIELDS[0]:adjusted[adj if isinstance(adj,str) else 'NOT_APPLICABLE']+=1
        out.append({'任務':label,'已核實可計算':counts['READY'],'尚未到期':counts['NOT_DUE'],'原始身分待證':counts['IDENTITY_PENDING'],'行情／日曆待證':counts['QUOTE_PENDING']+counts['CALENDAR_GAP']-reviewed_rows,'已核實歷史無價格（不可計算；上次回執）':reviewed_rows,'其他待證':sum(n for k,n in counts.items() if k not in ('READY','NOT_DUE','IDENTITY_PENDING','QUOTE_PENDING','CALENDAR_GAP','NOT_AUDITED')),'未鑑識':counts['NOT_AUDITED'],'市場範圍待核(含於行情待證)':scope_rows,'休市基準待核(含於行情待證)':reference_rows,'還原端點衝突(含於還原待證)':raw_conflicts if field==GAP_FIELDS[0] else None,'還原已核對':adjusted['VERIFIED'] if field==GAP_FIELDS[0] else None,'還原待證':sum(n for k,n in adjusted.items() if k not in ('VERIFIED','NOT_APPLICABLE')) if field==GAP_FIELDS[0] else None})
    return pd.DataFrame(out)



def period_summary(df,now=None):
    """R13 saved audit denominators; no claim of fresh remote data."""
    import pandas as pd
    import godpick_h250r7_tracking as r
    from godpick_h250r9_evidence import saved_nday
    now=now or datetime.now(r.TZ);rows=df.to_dict('records')
    ids=Counter(r.text(row.get('record_id')) for row in rows);out=[]
    for n in r.PERIODS:
        counts=Counter()
        for row in rows:
            rid=r.text(row.get('record_id'))
            if not rid or ids[rid]!=1 or not r.identity(row,now):counts['IDENTITY_PENDING']+=1;continue
            doc=r.parse(row.get(GAP_FIELDS[1]));periods=doc.get('periods')
            if doc.get('version')!=VERSION or doc.get('audit_revision')!='R13':counts['NOT_AUDITED']+=1;continue
            state=periods.get(str(n)) if isinstance(periods,dict) else doc.get('state')
            if state=='VERIFIED' and saved_nday(row,n,now) is None:state='PROOF_PENDING'
            counts[state if isinstance(state,str) else 'NOT_AUDITED']+=1
        verified=counts['VERIFIED'];not_due=counts['NOT_DUE'];unknown=counts['NOT_AUDITED']
        identity_pending=counts['IDENTITY_PENDING'];pending=len(rows)-verified-not_due-unknown-identity_pending
        out.append({'期間':f'T+{n}','歷史總筆數':len(rows),'R13已核實':verified,'尚未到期':not_due,'身分待證':identity_pending,'行情／日曆／證據待證':pending,'未完成R13鑑識':unknown})
    return pd.DataFrame(out)

def queue_from_rows(rows):
    import godpick_h250r7_tracking as r
    out=set();ids=Counter(r.text(row.get('record_id')) for row in rows)
    for row in rows:
        rid=r.text(row.get('record_id'))
        if not rid or ids[rid]!=1:continue
        for field in GAP_FIELDS:
            d=r.parse(row.get(field))
            if d.get('version')!=VERSION:continue
            for x in d.get('missing',[]) if isinstance(d.get('missing'),list) else []:
                if isinstance(x,dict) and x.get('market') in ('TWSE','TPEX') and re.fullmatch(r'\d{4,6}',str(x.get('code',''))) and re.fullmatch(r'\d{4}-\d{2}-\d{2}',str(x.get('day',''))):
                    out.add((x['market'],x['day'],x['code'],x.get('reason','')))
    return sorted(out)


def diagnostic_details(df):
    """Existing history rows with saved gaps; no invented date or identity."""
    import pandas as pd
    import godpick_h250r7_tracking as r
    items=[];rows=df.to_dict('records');ids=Counter(r.text(row.get('record_id')) for row in rows)
    for row in rows:
        for field,label in zip(GAP_FIELDS,('推薦後績效','正式N日績效','隔日命中')):
            rid=r.text(row.get('record_id'));doc=r.parse(row.get(field))
            if not rid or ids[rid]!=1:
                doc={'version':VERSION,'state':'IDENTITY_PENDING','reasons':r.identity_reasons(row,datetime.now(r.TZ),ids)}
            state=doc.get('state');adj=doc.get('adjusted')
            if doc.get('version')!=VERSION or not isinstance(state,str):continue
            if state in ('READY','NOT_DUE') and adj in (None,'VERIFIED'):continue
            reasons=doc.get('reasons') if isinstance(doc.get('reasons'),list) else []
            items.append({'record_id':r.text(row.get('record_id')),'股票代號':r.text(row.get('股票代號')),'原始推薦日期':r.text(row.get('推薦日期')),'任務':label,'診斷':state,'原因':'、'.join(str(z) for z in reasons),'還原查詢狀態':adj if isinstance(adj,str) else '', '精確缺漏行情': '、'.join(f"{x.get('market','')}:{x.get('code','')}:{x.get('day','')}" for x in (doc.get('missing') or []) if isinstance(x,dict)) if isinstance(doc.get('missing'),list) else '', '前次核實還原日': str(doc.get('prior_verified_day') or ''), '前次還原查詢結果':str(doc.get('previous_attempt_reason') or ''),'原市場':r.text(row.get('市場別')), '原推薦參考價':r.base_price(row), '休市參考核對':r.compact(doc.get('reference_review') or {}), '官方補證結果':r.compact(doc.get('source_review') or []), '還原原價端點核對':r.compact(doc.get('raw_endpoint_review') or {}),'第二端點核對':r.compact(doc.get('alternate_endpoint_review') or {}),'第二端點原因':str(doc.get('alternate_attempt_reason') or ''),'R27股份轉換估值':r.compact(doc.get('lifecycle_valuation') or {}),'R28除權息事件核對':r.compact(doc.get('corporate_action_review') or {})})
    return pd.DataFrame(items,columns=['record_id','股票代號','原始推薦日期','任務','診斷','原因','還原查詢狀態','精確缺漏行情','前次核實還原日','前次還原查詢結果','原市場','原推薦參考價','休市參考核對','官方補證結果','還原原價端點核對','第二端點核對','第二端點原因','R27股份轉換估值','R28除權息事件核對'])
