# -*- coding: utf-8 -*-
"""H255 additive research-pool triage. Never changes H126 or formal records.
History is public prospective research, NOT user recommendation/trade history.
Missing snapshots are not proof of first appearance or absent improvement.
"""
from collections import Counter, defaultdict
from datetime import datetime, date
from pathlib import Path
import io, math, re
import godpick_h190_market_archive as ar
import godpick_h191_opportunity_engine as tech
import godpick_h194_performance as perf
import godpick_h198_stage_review as stage
import godpick_h209_rolling_backtest as rolling
import godpick_h211_counterevidence as history_engine
import godpick_h252_rotation as rotation
import godpick_h253_resonance as chips
import godpick_h254_growth as growth
from godpick_h218_evidence import fingerprint
VERSION='V191-H255-COUNTERPROOF'
ROOT=Path(__file__).resolve().parent
LOOKBACK=10
SHEET='H255_重複反證研究'
PURPOSE='獨立研究分流／非正式買進'
BASIS='近10交易日H194/H209/H211前瞻研究（非正式推薦紀錄）；同日H191/H198與H252～254；原價非還原報酬；保留H126與原始權重'
STATES=('新增證據優先複核','近窗未見／研究複核','曾入研究／續追不置頂','歷史或技術待核','產業退潮／獨立觀察','反證排除優先池')

def finite(v):return isinstance(v,(int,float)) and not isinstance(v,bool) and math.isfinite(v)
def identity(r):return r['市場'],r['股票代號']
def valid_key(k):return k[0] in ar.URLS and isinstance(k[1],str) and re.fullmatch('[1-9][0-9]{3}',k[1]) is not None

def exact_day(x):
    try:return isinstance(x,str) and date.fromisoformat(x).isoformat()==x
    except (TypeError,ValueError):return False

def classify(t,day,ready,sector,seen,prior,complete,positive):
    """Only independently verified same-day technical data can qualify priority.
    A new anchor dated after latest known inclusion is positive evidence, not just a score change.
    Sector fade downgrades research only, never a stock-level stop-loss.
    """
    f=t.get('H211技術證據') or {};phase=t.get('H198階段');risks=[];new=[]
    usable=bool(ready and t.get('資料日期')==t.get('H198資料日期')==day and phase not in ('待補證',None,'') and all(finite(f.get(k)) for k in ('收盤','MA20','MA20前5日','5日漲跌%','20日漲跌%','量比')) and min(f['收盤'],f['MA20'],f['MA20前5日'],f['量比'])>0)
    if usable:
        if phase==stage.POOLS[3]:risks.append(str(t.get('H198反證') or 'H198突破反證'))
        if f['5日漲跌%']>15 or f['20日漲跌%']>30 or f['收盤']/f['MA20']>1.15:risks.append('漲幅或MA20乖離過大')
        if f['收盤']<f['MA20'] and f['MA20']<f['MA20前5日'] and f['5日漲跌%']<0:risks.append('跌破MA20且均線轉弱')
        if finite(f.get('60日區間位置%')) and f['60日區間位置%']>=90 and f['20日漲跌%']>=20 and f['5日漲跌%']<=0:risks.append('高位階漲勢衰退')
        if t.get('流動性通過') is not True:risks.append('流動性未達研究門檻')
        old_stop=prior.get('H198失效參考')
        if seen and prior.get('H198階段') in stage.POOLS[1:3] and finite(old_stop) and old_stop>0 and f['收盤']<old_stop:risks.append('收盤低於前次封存突破失效參考')
        anchor=t.get('H198突破基準日')
        if seen and phase in stage.POOLS[1:3] and exact_day(anchor) and max(seen)<anchor<=day:
            new.append('前次已見日後新突破：'+anchor)
        if seen and prior and phase==stage.POOLS[2] and prior.get('H198階段')==stage.POOLS[1] and exact_day(anchor) and anchor<=max(seen) and anchor==prior.get('H198突破基準日'):
            new.append('同一突破基準由待確認轉回測守穩')
    if risks:state=STATES[5]
    elif sector==rotation.FADE:state=STATES[4]
    elif not usable:state=STATES[3]
    elif not positive:state=STATES[2] if seen and prior and complete else STATES[3]
    elif seen and new:state=STATES[0]
    elif seen and prior and complete:state=STATES[2]
    elif seen:state=STATES[3]
    elif complete:state=STATES[1]
    else:state=STATES[3]
    return state,risks,new,usable

def prior_results(ss,oo,market,days,now):
    """Descriptive raw close-to-close evidence only; not return after execution/costs."""
    out=defaultdict(list)
    if market.errors:return out
    for k,s in ss.items():
        if k[0] not in days or perf.stamp(s['created_at'])>now or s['tier'] not in perf.TIERS[:3]:continue
        o=oo.get((*k,1))
        if not o or perf.stamp(o['resolved_at'])>now:continue
        ds=perf.confirmed_span(market,k[0],1,now)
        if not ds or ds[-1]!=o['target_day']:continue
        a=market.quotes(k[1],ds[0]).get(k[2]);b=market.quotes(k[1],ds[1]).get(k[2])
        if a!=s['base_close'] or b!=o['target_close'] or not perf.num(a) or not perf.num(b):continue
        out[k[1:]].append({'研究日':k[0],'出場參考日':ds[-1],'T+1原價%':round(100*(b/a-1),6)})
    return out

def build(root,body,now=None):
    root=Path(root);now=perf.stamp(now or datetime.now(ar.TZ));day=rotation.expected_day(now)
    out={'version':VERSION,'asof':now.isoformat(),'day':day,'status':'DATA_PENDING','basis':BASIS,'rows':[],'coverage':{},'history':{},'counts':{},'errors':[],'trade_authority_changed':False,'weight_multiplier':1.0}
    if body.get('day')!=day or perf.stamp(body['asof'])>now:out['errors'].append('H206資料日未核實');return out
    sig=ar._archive_manifest(root/'data/h190')[1];hsig=fingerprint(root)
    def other_sig():
        ps=[root/'stock_master_cache.json',root/'data/h190/health.json',*sorted((root/history_engine.REL).glob('*.json.gz'))]
        return tuple((str(p),p.stat().st_size,p.stat().st_mtime_ns) for p in ps if p.is_file())
    osig=other_sig();market=perf.Market(root,now);days=[d for d in market.days if d<day][-LOOKBACK:]
    if market.errors or day not in market.days or not days or market.span(days[0],len(days))!=days+[day]:out['errors'].append('交易日曆／封存待核');return out
    master={identity(r):r for r in tech.master_map(tech.read_json(root/'stock_master_cache.json',[])).values()}
    hits=defaultdict(set);src=defaultdict(set);history,errs=history_engine.read_history(root,days,now);out['errors'].extend(errs)
    for d,rs in history.items():
        for k in rs:hits[k].add(d);src[k].add('H211')
    ss={};oo={};ledger_ok=True;rolling_ok=True;h194days=set();h209days=set()
    try:
        ss,oo=perf.read_ledger(root)
        for (d,m,c),s in ss.items():
            if d in days and perf.stamp(s['created_at'])<=now:
                h194days.add(d)
                if s['tier'] in perf.TIERS[:3]:hits[m,c].add(d);src[m,c].add('H194')
    except (OSError,ValueError,TypeError,KeyError) as e:ledger_ok=False;out['errors'].append('H194 '+type(e).__name__)
    try:
        for s in rolling.read_signals(root,now,ledger=(ss,oo)):
            d,m,c=perf.sid(s)
            if s['source']=='H209' and d in days:h209days.add(d);hits[m,c].add(d);src[m,c].add('H209')
    except (OSError,ValueError,TypeError,KeyError) as e:rolling_ok=False;out['errors'].append('H209 '+type(e).__name__)
    # Full ten-window coverage of all three positive-only ledgers; even then absence
    # means not seen in these research partitions, never never-recommended.
    complete=bool(len(days)==LOOKBACK and set(days)==set(history)==h194days==h209days and ledger_ok and rolling_ok and not errs)
    out['history']={'預期日窗':days,'H194有研究封存日':sorted(h194days),'H209有研究封存日':sorted(h209days),'H211技術封存日':sorted(history),'完整日窗':complete,'口徑':'已見次數下限／非正式推薦紀錄'}
    t=tech.run(root,now=now);tm={identity(r):r for r in t['diagnostic']}
    if len(tm)!=len(t['diagnostic']):raise ValueError('duplicate current technical identity')
    for m in ar.URLS:
        cv=t.get('coverage',{}).get(m,{});n=sum(k[0]==m for k in master);v=cv.get('valid',0)
        ready=bool(t.get('calendar_fresh') and t.get('asof')==day and not t.get('archive_errors') and n>=100 and cv.get('total')==n and v/n>=.95)
        out['coverage'][m]={'主檔':n,'60日有效':v,'覆蓋率':v/n if n else 0,'技術達標':ready}
        if not ready:out['errors'].append(m+' H191最新日曆／60日共同母體待核')
    rot=rotation.from_snapshot(body,day=day,now=now);res=chips.from_snapshot(body,day=day,now=now);gro=growth.from_snapshot(body,day=day,now=now)
    sectors={(r['市場'],r['產業']):r['輪動'] for r in rot['sectors']};sources=defaultdict(list);positive=set()
    for r in rot['rows']:
        k=identity(r);sources[k].append('H252 '+r['研究分層']);
        if r['研究分層']=='量價活動共振':positive.add(k)
    for r in res['rows']:
        k=identity(r);sources[k].append('H253 '+r['研究分層']);
        if r['研究分層']==chips.FULL:positive.add(k)
    for r in gro['rows']:
        k=identity(r);sources[k].append('H254 '+r['研究分層']);
        if r['研究分層'] in growth.TIERS[:2] and not r.get('極端年增待查'):positive.add(k)
    for k,trow in tm.items():
        if out['coverage'][k[0]]['技術達標'] and trow.get('H198資料日期')==day and trow.get('H198階段') in stage.POOLS[:3] and trow.get('流動性通過') is True:
            sources[k].append('H198 '+trow['H198階段']);positive.add(k)
    raw=prior_results(ss,oo,market,days,now) if ledger_ok else {}
    for k in sorted(set(sources)|set(hits)):
        if k not in master:continue
        meta=master[k];trow=tm.get(k,{});seen=hits.get(k,set());latest=max(seen,default='');prior=history.get(latest,{}).get(k,{})
        sector=sectors.get((k[0],meta['產業']),rotation.PENDING)
        state,risk,new,usable=classify(trow,day,out['coverage'][k[0]]['技術達標'],sector,seen,prior,complete,k in positive)
        prev=raw.get(k,[]);last=max(prev,key=lambda r:r['研究日']) if prev else {}
        out['rows'].append({**{x:meta[x] for x in ('股票代號','股票名稱','市場','產業')},'資料日':day,'研究分流':state,'當前候選來源':sources.get(k,[]),'前瞻已見日數下限':len(seen) if ledger_ok or rolling_ok or history else None,'前瞻已見來源':sorted(src[k]),'最近已見日':latest,'前次完整技術證據':bool(prior),'近窗封存完整':complete,'產業輪動':sector,'同日技術有效':usable,'H198階段':trow.get('H198階段') if usable else None,'突破基準日':trow.get('H198突破基準日') if usable else None,'失效參考':trow.get('H198失效參考') if usable else None,'H256箱頂參考':trow.get('H198箱頂參考') if usable else None,'H256收盤參考':(trow.get('H211技術證據') or {}).get('收盤') if usable else None,'反證':risk,'新增技術證據':new,'最近核實T+1原價研究':last or None,'用途':PURPOSE})
    if not master:out['errors'].append('缺一般股主檔')
    out['rows'].sort(key=lambda r:(r['市場'],STATES.index(r['研究分流']),-len(r['新增技術證據']),r['股票代號']))
    out['counts']={**{s:sum(r['研究分流']==s for r in out['rows']) for s in STATES},'研究複核母體':len(out['rows']),'曾入前瞻研究':sum(bool(r['最近已見日']) for r in out['rows']),'具有核實T+1原價':sum(bool(r['最近核實T+1原價研究']) for r in out['rows'])}
    if sig!=ar._archive_manifest(root/'data/h190')[1] or hsig!=fingerprint(root) or osig!=other_sig():raise RuntimeError('H255 evidence changed; retry')
    out['status']='RESEARCH_READY' if complete and all(v['技術達標'] for v in out['coverage'].values()) else 'PARTIAL_EVIDENCE' if out['rows'] else 'DATA_PENDING'
    return out

def from_snapshot(body,day=None,now=None):
    now=perf.stamp(now or datetime.now(ar.TZ));r=body.get('h255',{})
    try:
        keys=[identity(x) for x in r['rows']];cv=r['coverage'];hist=r['history']
        days=hist['預期日窗'];history_full=bool(len(days)==LOOKBACK and len(set(days))==LOOKBACK and all(exact_day(d) and d<r['day'] for d in days) and days==sorted(days) and all(hist.get(k)==days for k in ('H194有研究封存日','H209有研究封存日','H211技術封存日')))
        if hist['完整日窗'] is True and not history_full:return pending()
        ready=hist['完整日窗'] is True and set(cv)==set(ar.URLS) and all(v['技術達標'] is True and v['覆蓋率']>=.95 for v in cv.values())
        if (r['version']==VERSION and r['day']==body['day']==rotation.expected_day(now) and (day is None or r['day']==str(day)) and perf.stamp(r['asof'])<=perf.stamp(body['asof'])<=now and r['trade_authority_changed'] is False and r['weight_multiplier']==1.0 and r['status'] in ('PARTIAL_EVIDENCE','RESEARCH_READY') and (r['status']=='RESEARCH_READY')==ready and len(keys)==len(set(keys)) and all(valid_key(k) for k in keys) and all(x['資料日']==r['day'] and x['用途']==PURPOSE and x['研究分流'] in STATES and (x['研究分流']!=STATES[4] or x['產業輪動']==rotation.FADE) and (x['研究分流']!=STATES[5] or (x['反證'] and x['同日技術有效'] is True)) and (x['研究分流'] not in STATES[:2] or (cv[x['市場']]['技術達標'] is True and x['同日技術有效'] is True and x['當前候選來源'] and not x['反證'] and x['產業輪動']!=rotation.FADE and ((x['研究分流']==STATES[0] and x['最近已見日'] and x['新增技術證據']) or (x['研究分流']==STATES[1] and hist['完整日窗'] is True and not x['最近已見日'])))) for x in r['rows'])):return r
    except (KeyError,TypeError,ValueError,AttributeError):pass
    return pending()

def pending():
    return {'version':VERSION,'day':'','status':'DATA_PENDING','rows':[],'coverage':{},'history':{},'counts':{},'errors':['缺當期H255封存或資料不一致'],'basis':BASIS,'trade_authority_changed':False}

def append(wb,r,*,compact=False,comparison=None):
    from godpick_h219_first_review import table
    rows=r['rows'];c=comparison or {};ix={identity(x):x for x in c.get('rows',[])} if c.get('same_run_verified') and c.get('day')==r['day'] else {}
    def add(x):
        a=ix.get(identity(x),{});return {**x,'本輪原授權對帳':a.get('本輪對帳','未核實原掃描／不推論買進')}
    if compact:
        # Separate priority and warning records; cap each group independently.
        rows=[add(x) for m in ar.URLS for s in STATES for x in [y for y in rows if y['市場']==m and y['研究分流']==s][:5]]
    s=table(wb,SHEET if compact else '01_研究分流',rows or [{'狀態':r['status'],'缺口':r['errors']}])
    if not compact:
        table(wb,'02_歷史封存',[r['history']]);table(wb,'03_證據覆蓋',[{'市場':k,**v} for k,v in r['coverage'].items()]);table(wb,'04_驗收',[{'資料日':r['day'],'狀態':r['status'],'口徑':BASIS,**r['counts']}]+[{'異常':x} for x in r['errors']])
    return s

def excel(r):
    from openpyxl import Workbook
    w=Workbook();w.remove(w.active);append(w,r);f=io.BytesIO();w.save(f);return f.getvalue()

def render(body):
    import streamlit as st
    import pandas as pd
    r=from_snapshot(body);st.subheader('H255｜重複研究、退潮與假突破反證');st.caption(f"{r['day']}｜{r['status']}｜{BASIS}")
    if r['status']!='RESEARCH_READY':st.warning('完整歷史或技術證據待核；不得推論首次推薦或沒有新證據。')
    st.dataframe(pd.DataFrame([r['counts']]),hide_index=True,use_container_width=True)
    st.dataframe(pd.DataFrame([x for x in r['rows'] if x['研究分流'] in STATES[:2]]),hide_index=True,use_container_width=True)
    with st.expander('完整研究分流、歷史與反證'):
        st.json(r['history']);st.json(r['coverage']);st.write(r['errors']);st.dataframe(pd.DataFrame(r['rows']),hide_index=True,use_container_width=True)
    if st.checkbox('產生 H255 反證研究 Excel',key='h255_export'):st.download_button('下載 H255 反證研究',excel(r),'H255_Counterproof.xlsx',mime='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
