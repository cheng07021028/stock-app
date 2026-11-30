# -*- coding: utf-8 -*-
"""H257 unified evidence triage, read-only research; no production weight or authority changes."""
from collections import Counter
from datetime import datetime,time
from pathlib import Path
import hashlib, json, io
import godpick_h190_market_archive as ar
import godpick_h194_performance as perf
import godpick_h252_rotation as rot
import godpick_h253_resonance as chips
import godpick_h254_growth as growth
import godpick_h255_counterproof as cp
import godpick_h256_risk_review as risk
import godpick_h251_shadow_learning as shadow
from godpick_h191_opportunity_engine import master_map,read_json
VERSION='V191-H257-UNIFIED-DECISION'
SHEET='H257_統一決策'
BASIS='同日證據交叉核對；不同證據領域計數（非統計獨立、非勝率或加權分數）；研究分流不改H126。未入候選不代表無機會。'
STATES=('條件風險研究','優先研究複核','曾入研究／續追','資料待核','退潮觀察','反證排除','未見候選／未評定')
SOURCES={'h252':rot.from_snapshot,'h253':chips.from_snapshot,'h254':growth.from_snapshot,'h255':cp.from_snapshot,'h256':risk.from_snapshot}

def key(x):return x['市場'],x['股票代號']
def digest(x):return hashlib.sha256(json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()).hexdigest()
def source_digest(body):return digest({k:body.get(k) for k in (*SOURCES,'h251_summary','day','asof')})
def pending(day='',asof='',reason='缺當期H257完整封存'):
    return {'version':VERSION,'day':day,'asof':asof,'status':'DATA_PENDING','rows':[],'coverage':{},'counts':{},'errors':[reason],'basis':BASIS,'trade_authority_changed':False,'weight_multiplier':1.0}

def index(rows,day):
    out={};bad=set()
    for r in rows:
        try:
            k=key(r)
            if not cp.valid_key(k) or r['資料日']!=day:continue
            if k in out:bad.add(k)
            out[k]=r
        except (KeyError,TypeError):continue
    return {k:v for k,v in out.items() if k not in bad},bad

def decide(meta,ix,day,now,conflict=False):
    k=key(meta);a,b,c,d,e=[ix[n].get(k,{}) for n in SOURCES]
    strong=[];positive=[];gaps=[];negative=[]
    if a:
        positive.append('H252 '+a['研究分層'])
        if a['研究分層']=='量價活動共振':strong.append('主流活動')
    if b:
        positive.append('H253 '+b['研究分層'])
        if b['研究分層']==chips.FULL:strong.append('抗跌籌碼')
    if c:
        positive.append('H254 '+c['研究分層'])
        # H254 technical evidence overlaps H255: count only one fundamental domain.
        if c['研究分層'] in growth.TIERS[:2]:strong.append('財報成長')
        if c.get('技術狀態')=='反證排除':negative.append('H254技術反證')
        if c.get('極端年增待查'):gaps.append('營收極端增幅待查')
    if d:
        positive.extend(d.get('新增技術證據',[]));negative.extend(d.get('反證',[]))
        if d.get('同日技術有效') is not True:gaps.append('同日技術待核')
        if not d.get('近窗封存完整'):gaps.append('十日歷史封存不足')
    if conflict:gaps.append('同市場同代號重複或名稱衝突')
    for n,v in zip(('主流','籌碼','財報','反證','風險'),(a,b,c,d,e)):
        if not v:gaps.append(n+'未見可用候選證據（非不合格）')
    candidate=bool(a or b or c or d or e)
    priority=bool(d.get('研究分流') in cp.STATES[:2] and d.get('同日技術有效') is True and strong and not conflict and not negative and d.get('產業輪動')!=rot.FADE)
    plan_status=e.get('狀態','未見條件情境')
    # Recompute conditional geometry rather than accepting arbitrary price fields.
    geom,_=risk.risk_geometry(d.get('H256收盤參考'),d.get('H256箱頂參考'),d.get('失效參考'),d.get('H198階段')) if priority else (None,None)
    plan_ok=bool(geom and plan_status=='CONDITIONAL_RESEARCH' and e.get('研究分流')==d.get('研究分流') and all(e.get(x)==v for x,v in geom.items()) and not (day<now.date().isoformat() and now.time()>=time(9)))
    # No live signals: on/after market open or after expected date, only research geometry.
    if plan_status=='CONDITIONAL_RESEARCH' and not plan_ok:plan_status='條件證據待核'
    if negative:state=STATES[5]
    elif d.get('產業輪動')==rot.FADE or d.get('研究分流')==cp.STATES[4]:state=STATES[4]
    elif conflict:state=STATES[3]
    elif priority:state=STATES[0] if plan_ok else STATES[1]
    elif d.get('研究分流')==cp.STATES[2]:state=STATES[2]
    elif candidate:state=STATES[3]
    else:state=STATES[6]
    return {**meta,'資料日':day,'決策分流':state,'獨立正向領域數':len(strong),'正向領域':strong,'正向證據':positive,'反向證據':list(dict.fromkeys(negative)),'缺證':gaps,'H252輪動':a.get('研究分層'),'H253籌碼':b.get('研究分層'),'H254財報':c.get('研究分層'),'H255反證分流':d.get('研究分流'),'H256風險狀態':plan_status,'條件開盤下限':geom['條件開盤下限'] if plan_ok else None,'條件開盤上限':geom['條件開盤上限'] if plan_ok else None,'原失效參考':geom['原失效參考'] if plan_ok else None,'2R所需原價':geom['2R所需原價'] if plan_ok else None,'模型風險%':geom['模型風險%'] if plan_ok else None,'隔日個股機率':None,'用途':'研究／非正式買進'}

def build(root,body,now=None):
    root=Path(root);now=perf.stamp(now or datetime.now(ar.TZ));day=body.get('day','');asof=body.get('asof','')
    out=pending(day,asof)
    if day!=rot.expected_day(now) or not asof or perf.stamp(asof)!=now:return out
    mf=root/'stock_master_cache.json';raw=mf.read_bytes() if mf.exists() else None
    master=master_map(read_json(mf,[]));ix={};conf=set();coverage={};errors=[]
    for n,fn in SOURCES.items():
        r=fn(body,now=now);rows=r.get('plans' if n=='h256' else 'rows',[]);ix[n],bad=index(rows,day);conf.update(bad)
        coverage[n]={'狀態':r['status'],'候選':len(ix[n]),'重複身分':len(bad),'覆蓋':r.get('coverage',{}),'缺口':r.get('errors',[])}
    mkeys={key(v) for v in master.values()}
    for n,rows in ix.items():
        for k,v in rows.items():
            if k not in mkeys:errors.append(n+' 不在一般股主檔：'+str(k));continue
            if v.get('股票名稱')!=master[k[1]]['股票名稱']:conf.add(k)
    ss=body.get('h251_summary',{});learning='DATA_PENDING'
    if ss.get('version')==shadow.VERSION and ss.get('day')==day and ss.get('asof')==asof and ss.get('trade_authority_changed') is False and ss.get('weight_multiplier')==1.0:learning=ss.get('status','DATA_PENDING')
    rows=[decide(v,ix,day,now,key(v) in conf) for v in master.values()]
    rows.sort(key=lambda r:(STATES.index(r['決策分流']),-r['獨立正向領域數'],r['市場'],r['股票代號']))
    counts={s:sum(r['決策分流']==s for r in rows) for s in STATES};counts['主檔母體']=len(rows);counts['有候選證據']=len(rows)-counts[STATES[-1]]
    if raw!=(mf.read_bytes() if mf.exists() else None):raise RuntimeError('H257 master changed; retry')
    if not master:errors.append('缺一般股主檔')
    if conf:errors.append('身分衝突隔離 '+str(len(conf)))
    return {**out,'status':'RESEARCH_TRIAGE' if master else 'DATA_PENDING','rows':rows,'counts':counts,'coverage':coverage,'errors':errors,'strategy_learning':learning,'source_digest':source_digest(body),'master_sha256':hashlib.sha256(raw).hexdigest() if raw else None}

def from_snapshot(body,day=None,now=None):
    now=perf.stamp(now or datetime.now(ar.TZ));r=body.get('h257',{})
    try:
        if not (r['version']==VERSION and r['trade_authority_changed'] is False and r['weight_multiplier']==1.0 and r['day']==body['day']==rot.expected_day(now) and (day is None or str(day)==r['day']) and perf.stamp(r['asof'])==perf.stamp(body['asof'])<=now and r['source_digest']==source_digest(body)):return pending()
        rows=r['rows'];ks=[key(x) for x in rows]
        if len(ks)!=len(set(ks)) or any(not cp.valid_key(k) for k in ks) or any(x['資料日']!=r['day'] or x['決策分流'] not in STATES or x['用途']!='研究／非正式買進' or x['隔日個股機率'] is not None for x in rows):return pending()
        # Re-evaluate decision rows from the validated source snapshot at seal time.
        stamp=perf.stamp(r['asof']);ix={};conf=set()
        for n,fn in SOURCES.items():
            v=fn(body,now=stamp);ix[n],bad=index(v.get('plans' if n=='h256' else 'rows',[]),r['day']);conf.update(bad)
        for x in rows:
            k=key(x);meta={i:x[i] for i in ('市場','股票代號','股票名稱','產業')};bad=k in conf or any(v.get(k,{}).get('股票名稱',x['股票名稱'])!=x['股票名稱'] for v in ix.values())
            if decide(meta,ix,r['day'],stamp,bad)!=x:return pending()
        if r['counts']['主檔母體']!=len(rows) or any(r['counts'][s]!=sum(x['決策分流']==s for x in rows) for s in STATES):return pending()
        # Do not show an old pre-open plan as current after open.
        if r['day']<now.date().isoformat() and (now.date()>stamp.date() or now.time()>=time(9)):
            rows=[{**x,'決策分流':STATES[1],'H256風險狀態':'歷史條件幾何／非即時訊號'} if x['決策分流']==STATES[0] else x for x in rows]
        counts={**r['counts'],**{s:sum(x['決策分流']==s for x in rows) for s in STATES}}
        return {**r,'rows':rows,'counts':counts}
    except (KeyError,TypeError,ValueError,AttributeError):return pending()

def compact_rows(r,comparison=None):
    c=comparison or {};ix={key(x):x for x in c.get('rows',[])} if c.get('same_run_verified') is True and c.get('day')==r['day'] else {}
    rr=r['rows'];picked=[]
    # Show all matched original authorized rows within the master, then limited examples per market and triage, no fabricated rank.
    for x in rr:
        if ix.get(key(x),{}).get('本輪對帳')=='H126原表有授權（仍依原表）':picked.append(x)
    seen={key(x) for x in picked}
    for m in ar.URLS:
        for s in STATES[:-1]:
            for x in [y for y in rr if y['市場']==m and y['決策分流']==s][:5]:
                if key(x) not in seen:picked.append(x);seen.add(key(x))
    return [dict({'股票代號':x['股票代號'],'股票名稱':x['股票名稱'],'市場':x['市場'],'決策分流':x['決策分流'],'H126原始狀態':ix.get(key(x),{}).get('H126原始狀態','未核實／依原表'),'本輪對帳':ix.get(key(x),{}).get('本輪對帳','未核實／不推論買進')},**{k:v for k,v in x.items() if k not in ('股票代號','股票名稱','市場','決策分流')}) for x in picked]

def append(wb,r,comparison=None,compact=False):
    from godpick_h219_first_review import table
    rows=compact_rows(r,comparison);s=table(wb,SHEET if compact else '01_統一決策',rows or [{'狀態':r['status'],'缺口':r['errors']}]);s.insert_rows(1);s['A1']=f"H257 研究分流，非買進；資料日 {r['day']}；母體 {r['counts'].get('主檔母體','待核')}；優先 {r['counts'].get(STATES[1],'待核')}；條件研究 {r['counts'].get(STATES[0],'待核')}；缺證 {r['counts'].get(STATES[3],'待核')}；每市場各分流最多5筆示例（主檔內已核對原授權另列）";s.freeze_panes='C3';s.auto_filter.ref=f'A2:{s.cell(s.max_row,s.max_column).coordinate}'
    if not compact:
        table(wb,'02_全母體證據',r['rows']);table(wb,'03_資料缺口',[{'來源':k,**v} for k,v in r['coverage'].items()]);table(wb,'04_主管摘要',[{'資料日':r['day'],'狀態':r['status'],'策略學習':r.get('strategy_learning'),**r['counts'],'口徑':BASIS,'缺口':r['errors']}])
    return s

def excel(r):
    from openpyxl import Workbook
    w=Workbook();w.remove(w.active);append(w,r);f=io.BytesIO();w.save(f);return f.getvalue()

def render(body):
    import streamlit as st
    import pandas as pd
    r=from_snapshot(body);st.subheader('H257｜統一股票決策清單');st.caption(f"{r['day']}｜{r['status']}｜{BASIS}");st.write(r['counts']);st.caption('H251 '+str(r.get('strategy_learning','DATA_PENDING'))+'；正式權重不變。')
    st.dataframe(pd.DataFrame(compact_rows(r)),hide_index=True,use_container_width=True)
    with st.expander('各來源缺口與覆蓋'):st.json(r['coverage'])
    if st.checkbox('產生 H257 統一決策 Excel',key='h257_export'):st.download_button('下載 H257 統一決策',excel(r),'H257_Decision.xlsx',mime='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
