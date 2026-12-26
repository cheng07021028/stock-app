# -*- coding: utf-8 -*-
"""H213 alternate official report evidence + daily research quality, no authority writes.
Monthly and daily market reports may have different trading scopes: evidence is
quarantined, never injected into H190 solely because prices agree.
"""
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure
from collections import Counter, defaultdict
from datetime import datetime, date, time, timedelta
from pathlib import Path
import io, re, time as wall
import godpick_h190_market_archive as ar
import godpick_h194_performance as perf
import godpick_h259r22_scope_governance as scope22
VERSION='V191-H213-QUALITY-GATE'
ROOT=Path(__file__).resolve().parent
REL=Path('data/h213')
URLS={'TWSE':'https://www.twse.com.tw/rwd/zh/afterTrading/STOCK_DAY','TPEX':'https://www.tpex.org.tw/www/zh-tw/afterTrading/tradingStock'}
WORKFLOWS={'H190':'h190_market_archive.yml','H194':'h194_daily_learning.yml','H209':'h209_rolling_backtest.yml','H195':'h195_daily_command.yml','H206':'h206_market_gap.yml'}


def monthly(raw,m,code,month,now,*,audit=None):
    """Require response-side code, dated named columns, explicit units; no synthetic bars."""
    now=perf.stamp(now)
    if m not in URLS or not re.fullmatch(r'[1-9]\d{3}',code) or not re.fullmatch(r'\d{4}-\d{2}',month) or month>now.date().isoformat()[:7] or not isinstance(raw,dict):raise ValueError('invalid monthly request')
    if str(raw.get('stat','')).lower() not in ('','ok'):raise ValueError('upstream rejected request')
    candidates=[]
    for t in raw.get('tables') or [raw]:
        if not isinstance(t,dict):continue
        f=[ar._field(x) for x in t.get('fields',t.get('headers',[]))]
        aliases={'d':('日期','成交日期'),'o':ar.ALIASES['open'],'h':ar.ALIASES['high'],'l':ar.ALIASES['low'],'c':ar.ALIASES['close'],'v':('成交股數','成交股數(股)','成交量(股)','成交仟股','成交千股','成交股數(仟股)','成交股數(千股)','成交量(仟股)','成交量(千股)','成交量(張)','成交張數','成交張數(張)'),'a':('成交金額','成交金額(元)','成交金額(仟元)','成交金額(千元)','成交仟元','成交千元'),'n':ar.ALIASES['trades']+('成交筆數(筆)','成交筆數(次)')}
        matches={k:[i for i,x in enumerate(f) if x in names] for k,names in aliases.items()}
        if all(len(v)==1 for v in matches.values()):candidates.append((t,f,{k:v[0] for k,v in matches.items()}))
    if len(candidates)!=1:raise ValueError('monthly fields absent/ambiguous')
    t,f,i=candidates[0]
    ids=set()
    for obj in (raw,t):
        for k in ('stockNo','code','stockCode','股票代號','證券代號'):
            if obj.get(k) is not None:ids.add(str(obj[k]).strip())
        for k in ('title','subtitle','name'):
            ids.update(re.findall(r'(?<!\d)([1-9]\d{3})(?!\d|年)',str(obj.get(k,''))))
    if ids!={code}:raise ValueError('response stock identity not proven')
    vf,af=f[i['v']],f[i['a']]
    # TPEX unlabeled amount is ambiguous; do not assume thousands from position.
    if m=='TPEX' and af=='成交金額':raise ValueError('TPEX amount unit not explicit')
    vs=1000 if any(x in vf for x in ('千','仟','張')) else 1
    a_s=1000 if any(x in af for x in ('千','仟')) else 1
    rows={};states={}
    for x in t.get('data',[]):
        if not isinstance(x,(list,tuple)) or len(x)<=max(i.values()):raise ValueError('short monthly row')
        d=ar._day(str(x[i['d']]).replace('*','').replace('＊',''))
        if d[:7]!=month or d in states:raise ValueError('monthly date mismatch/duplicate')
        if d>now.date().isoformat() or (d==now.date().isoformat() and now.time()<time(18,15)):raise ValueError('future or intraday monthly row')
        o,h,l,c,v,a,n=[ar._num(x[i[k]]) for k in ('o','h','l','c','v','a','n')]
        # TPEX monthly lots/thousand currency may be displayed at lower precision
        # than a full-market report. Zero displayed lots with amount/trades is
        # not a suspension proof, and even all-zero is source-scope only.
        if audit is not None:
            scope='DISPLAYED_LOTS_OR_THOUSANDS' if vs==1000 or a_s==1000 else 'EXACT_UNIT_LABELS_NOT_SCOPE_PROOF'
            hint=('ZERO_DISPLAY_VOLUME_WITH_ACTIVITY' if v==0 and ((a is not None and a>0) or (n is not None and n>0)) else
                  'ZERO_DISPLAY_ALL_ACTIVITY_FIELDS' if v==a==n==0 else
                  'OHLC_UNAVAILABLE' if any(y is None or y<=0 for y in (o,h,l,c)) else 'REPORTED_OHLC')
            audit[d]={'月報欄位精度':scope,'月報顯示量':v,'月報顯示金額':a,'月報顯示筆數':n,'月報量單位':vf,'月報金額單位':af,'月報證據分類':hint}
        if v==0 and a==0 and n==0:states[d]='OFFICIAL_ZERO_VOLUME';continue
        if any(y is None or y<=0 for y in (o,h,l,c,v,a,n)) or h<max(o,l,c) or l>min(o,h,c) or not (v*vs).is_integer() or not (a*a_s).is_integer() or not n.is_integer() or not l*.5<=a*a_s/(v*vs)<=h*2:
            states[d]='INVALID_OR_NO_QUOTE';continue
        rows[d]=[code,o,h,l,c,int(v*vs),int(a*a_s),int(n)];states[d]='POSITIVE_QUOTE'
    if not states:raise ValueError('empty monthly report; not proof of suspension')
    return rows,states


def compare(root,m,code,month,raw,now,missing):
    now=perf.stamp(now);p=Path(root)/'data/h190';audit={};rows,states=monthly(raw,m,code,month,now,audit=audit)
    cal,markets,_,errors=ar._index(p,asof=now)
    if errors:raise ValueError('base archive errors')
    overlap=0;conflicts=[];result=[]
    for d,r in rows.items():
        if d not in cal.get(month,set()) or d not in markets[m]:continue
        old=ar.quote_rows(p,m,d,now).get(code)
        if old:
            if old[0]==r:overlap+=1
            else:conflicts.append(d)
    for d in sorted(set(missing)):
        if d[:7]!=month or d not in cal.get(month,set()) or d not in markets[m]:continue
        if code in ar.quote_rows(p,m,d,now):continue
        state=states.get(d,'NOT_LISTED_IN_REPORT')
        if state=='POSITIVE_QUOTE':state='SCOPE_REVIEW' if conflicts or overlap<3 else 'CROSS_REPORT_CANDIDATE'
        result.append({'市場':m,'股票代號':code,'交易日':d,'補證狀態':state,'一致重疊日':overlap,'衝突日數':len(conflicts),'來源':URLS[m],'限制':'月表與整日成交範圍未獨立證實；不注入H190；停牌及上市狀態需公告核實',**audit.get(d,{})})
    return result,conflicts


def collect(root=ROOT,now=None,*,budget=6,http=None,pause=1.5):
    from godpick_h212_data_recovery import gaps
    if not 1<=budget<=8:raise ValueError('budget 1..8')
    live=now is None;now=perf.stamp(now or datetime.now(ar.TZ));root=Path(root)
    if http is None:
        import requests
        http=requests.Session()
    g=gaps(root,now);q=defaultdict(set);state={};p=root/REL/'monthly_health.json'
    try:
        old=ar._read(p)
        if old['version']==VERSION and perf.stamp(old['asof'])<=now:state=old['attempts']
    except (OSError,ValueError,KeyError,TypeError):pass
    state={k:v for k,v in state.items() if k.split(':')[-1]>=(now.date()-timedelta(days=120)).isoformat()[:7]}
    near={};route_days=defaultdict(set)
    for r in g['stock_gaps']:
        for d in r['缺日期'].split('、'):
            if d:
                key=(r['市場'],r['股票代號'],d[:7]);q[key].add(d)
                if g.get('calendar_days')==60 and r.get('缺日數') in (1,2):near[key]=r['缺日數']
                if d in (r.get('r27_other_market_review') or {}).get('days',[]):route_days[key].add(d)
    # R16: use the existing monthly request budget to prioritize actual H206
    # paired-session gaps, single missing day first; preserve other queue work.
    targets={};priority_error=None
    try:
        from godpick_h206_market_gap import build as market_build
        from godpick_h258_calendar import latest_quote_status
        from godpick_h259r16_gap_triage import pair_targets
        pair=latest_quote_status(root/'data/h190',now)
        if pair.get('paired_ready') is True:
            snapshot=market_build(root,now)
            if snapshot.get('day')==pair.get('latest'):
                targets=pair_targets(snapshot)
                for k,v in targets.items():q[k].update(v['days'])
    except Exception as exc:priority_error=type(exc).__name__
    # Reserve two thirds for TPEX initially, but never starve TWSE.
    queues={m:[] for m in URLS}
    def evidence_priority(k,ds):
        # Rank current gaps without dated evidence above repeated known
        # no-quote reports, within the existing H206 priority class.
        known=scope22.monthly_evidence(':'.join(k),state.get(':'.join(k),{}),now)
        unseen=sum(d not in known for d in ds)
        positive=sum(known.get(d,{}).get('detail',{}).get('補證狀態') in ('CROSS_REPORT_CANDIDATE','SCOPE_REVIEW') for d in ds)
        return (bool(ds and set(ds)<=route_days.get(k,set())),0 if unseen else 1 if positive else 2, -unseen)
    for k,ds in sorted(q.items(),key=lambda x:(targets.get(x[0],{}).get('priority',3),*evidence_priority(x[0],targets.get(x[0],{}).get('days',x[1])),near.get(x[0],3),-len(x[1]),x[0])):
        old=state.get(':'.join(k),{})
        try:
            at=perf.stamp(old['at'])
            # R18: a monthly request made before the target close or for a
            # different set of dates cannot stand in for current gap evidence.
            # Record requested dates even for empty reports to avoid repeat loops.
            days=set(targets.get(k,{}).get('days',()))
            # R21: a previously unrequested historical date is a distinct gap.
            # Only bypass for explicitly recorded request scopes; no blanket legacy retry.
            requested=old.get('requested_days')
            if isinstance(requested,list):days.update(ds)
            new_day=old['status']=='EVIDENCE_ONLY' and any(
                d>at.date().isoformat() or (d==at.date().isoformat() and at.time()<time(18,15))
                or (isinstance(requested,list) and d not in requested) for d in days)
            hours=2 if k in targets and old['status']=='ERROR' else 24 if old['status']=='ERROR' else 168
            if at+timedelta(hours=hours)>now and not new_day:continue
        except (ValueError,KeyError,TypeError):pass
        queues[k[0]].append((k,ds))
    tries=[];fail=Counter();order=('TPEX','TWSE','TPEX');n=0;retried=set()
    while n<budget and any(queues.values()):
        for m in order:
            if n>=budget:break
            if fail[m]>=2:queues[m]=[]
            if not queues[m]:continue
            if (n < (budget*2+2)//3 and queues[m][0][0] not in targets
                    and any(fail[mk]<2 and qs and qs[0][0] in targets for mk,qs in queues.items())):
                continue
            (m,c,month),ds=queues[m].pop(0);k=':'.join((m,c,month));n+=1
            try:
                params={'date':month.replace('-','')+'01','stockNo':c,'response':'json'} if m=='TWSE' else {'date':month.replace('-','/')+'/01','code':c,'response':'json'}
                raw=ar._get(http,URLS[m],params,12);obs=perf.stamp(datetime.now(ar.TZ)) if live else now
                detail,conflicts=compare(root,m,c,month,raw,obs,ds)
                body={'version':VERSION,'asof':obs.isoformat(),'market':m,'code':c,'month':month,'source':URLS[m],'raw':raw,'detail':detail,'conflicts':conflicts}
                out=root/REL/'monthly'/m/c/month/(obs.strftime('%Y%m%dT%H%M%S%f')+'.json.gz')
                perf.immutable(out,body);v={'status':'EVIDENCE_ONLY','detail':detail,'conflicts':conflicts,'r22_observed_at':obs.isoformat()};fail[m]=0
            except Exception as e:
                v={'status':'ERROR','reason':str(e)[:160],'detail':[]};fail[m]+=1
                # At most one timeout retry per stock-month per invocation, at
                # next same-market turn, inside the original HTTP request budget.
                if scope22.is_timeout(e) and state.get(k,{}).get('status')!='ERROR' and k not in retried and n<budget and fail[m]<2:
                    queues[m].insert(0,((m,c,month),ds));retried.add(k);v['r22_timeout_retry_queued']=True
            stamp=perf.stamp(datetime.now(ar.TZ)) if live else now
            previous=scope22.monthly_evidence(k,state.get(k,{}),stamp)
            current={**v,'requested_days':sorted(ds),'at':stamp.isoformat(),'r22_dated_evidence':previous}
            current['r22_dated_evidence']=scope22.monthly_evidence(k,current,stamp)
            state[k]=current
            # Keep the per-run log compact; dated history is in sealed state.
            tries.append({'market':m,'code':c,'month':month,'h206_pair_priority':(m,c,month) in targets,'history_near_complete_days':near.get((m,c,month)),**{key:val for key,val in current.items() if key!='r22_dated_evidence'}});wall.sleep(pause)
    final_keys={(x['market'],x['code'],x['month']) for x in tries}
    unresolved=[{'market':mk,'code':co,'month':mo,'reason':state[':'.join((mk,co,mo))].get('reason')} for mk,co,mo in sorted(final_keys) if state[':'.join((mk,co,mo))]['status']=='ERROR']
    result={'version':VERSION,'asof':(perf.stamp(datetime.now(ar.TZ)) if live else now).isoformat(),'requests':n,'attempts':state,'tried':tries,'promoted_rows':0,'r22_timeout_requeues':len(retried),'r27_queue_policy':'H206_PRIORITY_THEN_SAME_MARKET_AND_DATED_EVIDENCE','r25_timeout_retry_policy':'NEXT_SAME_MARKET_TURN_WITHIN_BUDGET','r25_timeout_retry_attempted':sum(max(0,sum((y['market'],y['code'],y['month'])==key for y in tries)-1) for key in final_keys),'r22_unresolved_errors':unresolved,'h206_priority_requests':sum(x['h206_pair_priority'] for x in tries),'h206_priority_targets':len(targets),'h206_priority_error':priority_error,'history_near_complete_requests':sum(x['history_near_complete_days'] in (1,2) for x in tries),'history_near_complete_targets':len(near),'trade_authority_changed':False}
    ar._write(p,ar._seal(result));return result


def h206_pair_status(snapshot, target):
    """Use exact paired counts, not a rounded percentage or a changed universe."""
    if (not isinstance(snapshot,dict) or not target or snapshot.get('day')!=target
            or snapshot.get('trade_authority_changed') is not False or snapshot.get('errors')):
        return None
    coverage=snapshot.get('coverage')
    if not isinstance(coverage,dict) or set(coverage)!=set(URLS):return None
    deficits={}
    for market,cv in coverage.items():
        if not isinstance(cv,dict):return None
        n,k=cv.get('主檔一般股'),cv.get('雙日有價')
        if type(n) is not int or type(k) is not int or not 0<=k<=n<=100000 or not n:return None
        deficits[market]=max(0,(95*n+99)//100-k)
    return deficits


def h206_recovery_route(candidate, published, target):
    """H260-R17: repair source coverage before requesting publication.

    Candidate uses the current H190 data, published is the digest-checked
    main snapshot. Missing/corrupt evidence never grants readiness.
    """
    gaps=h206_pair_status(candidate,target)
    sealed=h206_pair_status(published,target)
    pub_ok=bool(sealed is not None and not any(sealed.values()) and published.get('status')=='MARKET_READY')
    if gaps is None:return {'ready':False,'route':'','reason':'CURRENT_PAIR_UNVERIFIED','deficits':{}}
    if any(gaps.values()):
        # R22: publish the verified *current* deficit first if main is still
        # on a prior day. R19 permits partial diagnostic publication, so
        # continuously repairing H190 against yesterday's published gap is
        # no longer appropriate. The next quality sweep repairs coverage.
        if (sealed is None and candidate.get('expected_day')==target
                and candidate.get('status')=='PARTIAL_OR_STALE'):
            return {'ready':False,'route':'H206','reason':'CURRENT_GAP_PUBLICATION_PENDING','deficits':gaps}
        return {'ready':False,'route':'H190','reason':'PAIR_COVERAGE_PENDING','deficits':gaps}
    if candidate.get('status')!='MARKET_READY':
        return {'ready':False,'route':'','reason':'CURRENT_PAIR_NOT_READY','deficits':gaps}
    return {'ready':pub_ok,'route':'' if pub_ok else 'H206',
            'reason':'PUBLISHED_VERIFIED' if pub_ok else 'PUBLICATION_PENDING','deficits':gaps}


def recovery_plan(now,day,checks):
    """Evening prerequisites or daytime repair of a verified prior session.
    No request after midnight, no guessed holiday, no authority mutation.
    """
    now=perf.stamp(now)
    if not is_session(now):return []
    if time(8)<=now.time()<time(18,15):
        proof=checks.get('h260r18_prior_pair') or {}
        if (checks.get('archive_ok') and checks.get('calendar') and checks.get('both_quotes')
                and proof.get('version')=='H260-R18' and proof.get('verified') is True
                and proof.get('day')==day and day<now.date().isoformat()
                and proof.get('route')==checks.get('H206_recovery') and proof.get('route') in ('H190','H206')):
            return [proof['route']]
        return []
    if now.time()<time(18,15) or now.time()>=time(23,35):return []
    if not checks.get('archive_ok'):return [] # corruption requires manual audit
    if day!=now.date().isoformat() or not checks.get('calendar') or not checks.get('both_quotes'):return ['H190']
    # H194 and H195 can proceed independently after official quotes; H209 follows H194.
    out=[]
    # Reuse the existing H213 cooldown, daily dispatch cap and active-run guard.
    h206_route=checks.get('H206_recovery')
    if h206_route in ('H190','H206'):out.append(h206_route)
    if not checks.get('H194'):out.append('H194')
    elif not checks.get('H209'):out.append('H209')
    if not checks.get('H195'):out.append('H195')
    return out



def jump_audit(root,now,gap):
    from godpick_h209_rolling_backtest import read_actions
    p=Path(root)/'data/h190';_,_,rows,errors=ar._index(p,asof=now);out=[];cache={}
    if errors:return out
    for r in gap['stock_gaps']:
        if '跳空' not in r['原診斷']:continue
        m,c=r['市場'],r['股票代號'];seq=sorted(rows.get((m,c),[]))[-60:]
        for a,b in zip(seq,seq[1:]):
            if not a[4] or (abs(b[1]/a[4]-1)<=.12 and abs(b[4]/a[4]-1)<=.15):continue
            d=b[0];k=(m,d)
            if k not in cache:
                try:cache[k]=read_actions(root,m,d,now)[0]
                except (OSError,ValueError,KeyError,TypeError):cache[k]=None
            v=cache[k];event=v.get(c) if v is not None else None
            status='權息證據待抓' if v is None else '官方表無該股權息／其他事件待查' if event is None else '前收盤一致／權息事件已核' if event['previous_close'] is not None and abs(event['previous_close']-a[4])<=.011 else '權息前價衝突／人工核對'
            out.append({'市場':m,'股票代號':c,'交易日':d,'原始前收盤':a[4],'原始開盤':b[1],'原始收盤':b[4],'權息狀態':status,'權息事件':event,'限制':'不改寫原始價格或自動解除技術跳空排除'})
    return out

def quality(root=ROOT,now=None,*,technical=None,market_report=None,recovery_report=None):
    from godpick_h212_data_recovery import run
    from godpick_h206_market_gap import build, load
    from godpick_h209_rolling_backtest import read_signals
    from godpick_h211_counterevidence import read_history
    from godpick_h195_command_center import VERSION as JV,REL as JR
    root=Path(root);now=perf.stamp(now or datetime.now(ar.TZ));b=market_report if market_report is not None else build(root,now);h=recovery_report if recovery_report is not None else run(root,now,technical=technical,market_report=b);m=perf.Market(root,now);day=b['day'];today=now.date().isoformat();obs=m.cal_observed.get(today[:7]);closed=bool(obs and obs.date().isoformat()==today and obs.time()>=time(18,15) and today not in m.days);target=today if now.time()>=time(18,15) and is_session(now) and not closed else day;checks={'archive_ok':not m.errors,'calendar':m.today_confirmed(target) if target==today else target in m.days,'both_quotes':bool(target) and all(m.quotes(x,target) for x in URLS)};errors=[]
    try:
        ss,_=perf.read_ledger(root);checks['H194']=any(k[0]==target and perf.stamp(v['created_at'])<=now for k,v in ss.items())
        s2=read_signals(root,now);checks['H209']=any(s['source']=='H209' and s['signal_day']==target for s in s2)
        prior={k for k,v in ss.items() if perf.stamp(v['created_at'])<=now and v['tier'] in perf.TIERS[:3]}
    except Exception as e:errors.append('ledger: '+str(e)[:150]);prior=set();checks['H194']=checks['H209']=False
    try:
        j=ar._read(root/JR);ts=perf.stamp(j['asof']);checks['H195']=j['version']==JV and j['trade_authority_changed'] is False and ts<=now and ts.date().isoformat()>=target and j['market_day']==target and j['technical_current'] is True and j['status']=='RESEARCH_AVAILABLE' and j['health'].get('technical_status')=='CROSS_MARKET_RESEARCH_READY' and not j.get('errors') and not j['health'].get('financial_errors')
    except FileNotFoundError:checks['H195']=False
    except Exception as e:checks['H195']=False;errors.append('H195: '+str(e)[:150])
    hist,errs=read_history(root,[target] if target else [],now);checks['H211']=bool(hist.get(target));errors+=errs
    # Independently inspect the published H206 artifact, not just H190 day availability.
    h206=h206_recovery_route(b,load(root,now),target)
    from godpick_h259r16_gap_triage import audit as gap_audit
    h206['gap_audit']=gap_audit(root,b,now) if b.get('day')==target else {'rows':[],'classification':{},'status':'PAIR_DATE_MISMATCH'}
    checks['H206_recovery']=h206['route']
    from godpick_h258_calendar import latest_quote_status
    prior_pair={}
    if time(8)<=now.time()<time(18,15) and day and day==target and day<today and h206['route'] in ('H190','H206'):
        try:
            pair=latest_quote_status(root/'data/h190',now)
            if pair.get('paired_ready') is True and pair.get('latest')==day and not b.get('errors'):
                prior_pair={'version':'H260-R18','day':day,'verified':True,'route':h206['route']}
        except (OSError,ValueError,TypeError,KeyError):pass
    checks['h260r18_prior_pair']=prior_pair
    coverage=h['gap']['coverage'];complete=all(coverage.get(x,{}).get('ratio',0)>=.95 for x in URLS)
    leader=[]
    for x in URLS:
        v=b['prior_research'].get(x,{});cv=b['coverage'].get(x,{});rr=[r for r in b['rows'] if r['市場']==x];prev=b['previous_day'];prior_n=sum(k[:2]==(prev,x) for k in prior)
        eligible=b['status']=='MARKET_READY' and not errors and prior_n>0 and bool(rr) and v.get('可比較強勢股')==len(rr) and (cv.get('雙日覆蓋率%') or 0)>=95
        hits=sum((prev,x,r['股票代號']) in prior and r['前日研究對帳']=='前日已入研究封存' for r in rr) if eligible else None
        leader.append({'市場':x,'日期':day,'前日':prev,'強勢榜樣本':len(rr),'前日研究數':prior_n or None,'命中數':hits,'研究榜召回率':hits/len(rr) if eligible else None,'狀態':'VALID_RESEARCH_RECALL' if eligible else 'PENDING','限制':'前日已存在研究清單之命中比例，不代表完整策略漏選率；H206每市場最多20檔、原始價格強勢榜；非全市場預測勝率或正式買進績效'})
    gates=[('歷史60日雙市場覆蓋',complete),('原始封存完整',checks['archive_ok'] and not errors),('驗收日官方交易日曆',checks['calendar']),('驗收日雙市場行情',checks['both_quotes']),('H194驗收日研究',checks['H194']),('H209驗收日召回封存',checks['H209']),('H195驗收日研究',checks['H195']),('H211驗收日證據',checks['H211']),('H206同日雙市場發布驗收',h206['ready']),('成熟含成本淨績效',h['counts']['valid_rows']>0)]
    # No arbitrary weighted score masquerading as selection accuracy.
    status='RESEARCH_PIPELINE_READY' if all(v for _,v in gates) else 'WAITING_EVIDENCE'
    plan=recovery_plan(now,day,checks) if not errors else []
    try:
        mh=ar._read(root/REL/'monthly_health.json');mh=mh if mh['version']==VERSION and perf.stamp(mh['asof'])<=now else {}
    except (OSError,ValueError,KeyError,TypeError):mh={}
    return {'version':VERSION,'asof':now.isoformat(),'session':target,'leader_session':day,'status':status,'checks':[{'環節':k,'狀態':'PASS' if v else 'PENDING'} for k,v in gates],'passed':sum(bool(v) for _,v in gates),'total':len(gates),'coverage':coverage,'counts':h['counts'],'capture':h['capture'],'recall':leader,'monthly':mh.get('tried',[]),'monthly_detail':[r for v in mh.get('attempts',{}).values() if perf.stamp(v['at'])<=now for r in v.get('detail',[])],'jumps':jump_audit(root,now,h['gap']),'repair_plan':plan,'h260r17_h206':h206,'h260r18_prior_pair':prior_pair,'errors':errors+m.errors,'trade_authority_changed':False}


def excel(r):
    import openpyxl
    from openpyxl.styles import Font,PatternFill
    from openpyxl.utils import get_column_letter
    w=openpyxl.Workbook();w.remove(w.active)
    for name,rs in [('01_主管驗收',[{'日期':r['session'],'觀測':r['asof'],'狀態':r['status'],'通過':r['passed'],'環節':r['total'],**r['counts']}]),('02_品質閘門',r['checks']),('03_行情覆蓋',[{'市場':k,**v} for k,v in r['coverage'].items()]),('04_封存管線',r['capture']),('05_研究召回',r['recall']),('06_月表補證',r['monthly_detail']),('07_復原計畫',[{'工作流':v} for v in r['repair_plan']]),('08_錯誤',[{'錯誤':v} for v in r['errors']]),('09_權息跳空',r['jumps'])]:
        s=w.create_sheet(name);keys=list(dict.fromkeys(k for x in rs for k in x))
        if not keys:s.append(['無資料／待補證']);continue
        s.append(keys)
        for x in rs:
            vals=[]
            for k in keys:
                v=x.get(k)
                if isinstance(v,(list,dict)):v=str(v)
                if isinstance(v,str) and v[:1] in ('=','+','-','@'):v="'"+v
                vals.append(v)
            s.append(vals)
        s.freeze_panes='A2';s.auto_filter.ref=s.dimensions
        for i,k in enumerate(keys,1):
            c=s.cell(1,i);c.font=Font(bold=True,color='FFFFFF');c.fill=PatternFill('solid',fgColor='173A56');s.column_dimensions[get_column_letter(i)].width=min(50,max(14,len(k)*2+4))
            if k in ('研究榜召回率','ratio'):
                for cell in list(s.columns)[i-1][1:]:cell.number_format='0.00%'
    buf=io.BytesIO();w.save(buf);return buf.getvalue()
