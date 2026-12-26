# -*- coding: utf-8 -*-
"""H252 close-to-close rotation research. No orders, H126 or weight changes.
Turnover share is traded activity, not net capital inflow. Current master is not
point-in-time historical membership. Use only an exact common seven-session panel.
"""
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure
from collections import defaultdict, Counter
from datetime import datetime, timedelta, time
from pathlib import Path
import statistics as stats
import math, io
import godpick_h190_market_archive as ar
import godpick_h194_performance as p
from godpick_h191_opportunity_engine import master_map, read_json
VERSION='V191-H252-ROTATION'
ROOT=Path(__file__).resolve().parent
MIN_COVERAGE=.95; MIN_MARKET=100; MIN_SECTOR=5; MIN_AMOUNT=20_000_000
EMERGING='新興主流'; PERSIST='延續主流'; FADE='主流退潮'; OTHER='其他／分歧'; PENDING='證據待核'
UNKNOWN={'','未知','未分類','其他','其他類'}
BASIS='七個連續交易日、前後各三日原價變動及成交額占比；現行產業主檔；非淨流入、非含息報酬、非買進授權'

def expected_day(now):
    d=now.date() if now.time()>=time(18,15) else now.date()-timedelta(days=1)
    while not is_session(d):d-=timedelta(days=1)
    return d.isoformat() # conservative on holidays; never promote stale data

def valid(q):
    return isinstance(q,(list,tuple)) and len(q)==2 and all(not isinstance(x,bool) and isinstance(x,(int,float)) and math.isfinite(x) and x>0 for x in q)

def panel(master,market,quotes):
    """Common denominator for BOTH windows; exclude suspicious daily raw jumps."""
    universe={c:r for c,r in master.items() if r['市場']==market}
    common=set(universe).intersection(*(q.keys() for q in quotes)) if len(quotes)==7 else set()
    clean={};invalid=0;jump=0
    for c in sorted(common):
        seq=[q[c] for q in quotes]
        if not all(valid(x) for x in seq):invalid+=1;continue
        if any(abs(b[0]/a[0]-1)>.15+1e-12 for a,b in zip(seq,seq[1:])):jump+=1;continue
        a=[x[0] for x in seq];v=[x[1] for x in seq]
        clean[c]=(a[3]/a[0]-1,a[6]/a[3]-1,sum(v[1:4]),sum(v[4:7]),a[6]/a[5]-1,v[-1])
    n=len(universe); k=len(clean); ready=bool(n and k>=MIN_MARKET and k/n>=MIN_COVERAGE)
    coverage={'逐日缺行情':[len(set(universe)-set(q)) for q in quotes],'主檔':n,'七日齊全':len(common),'價格跳動排除':jump,'格式異常':invalid,'有效':k,'覆蓋率':k/n if n else None,'達標':ready}
    if not ready:return coverage,[],[]
    ma=stats.median(x[0] for x in clean.values());mb=stats.median(x[1] for x in clean.values());ta=sum(x[2] for x in clean.values());tb=sum(x[3] for x in clean.values())
    groups=defaultdict(set)
    for c,r in universe.items():
        name=r['產業'].strip()
        if name not in UNKNOWN:groups[name].add(c)
    sectors=[];stocks=[]
    for name,codes in sorted(groups.items()):
        cc=sorted(codes&clean.keys());n=len(codes);k=len(cc)
        if n<MIN_SECTOR or k/n<MIN_COVERAGE:
            sectors.append({'市場':market,'產業':name,'主檔':n,'有效':k,'覆蓋率':k/n,'輪動':PENDING});continue
        xs=[clean[c] for c in cc];pa=stats.median(x[0] for x in xs);pb=stats.median(x[1] for x in xs);ba=sum(x[0]>0 for x in xs)/k;bb=sum(x[1]>0 for x in xs)/k;sa=sum(x[2] for x in xs)/ta;sb=sum(x[3] for x in xs)/tb;delta=sb-sa
        old=pa-ma>=.01 and ba>=.6;new=pb-mb>=.01 and bb>=.6
        cls=PERSIST if old and new else EMERGING if new else FADE if old else OTHER
        # Price leadership + rising activity share are distinct requirements.
        active=new and delta>1e-12
        sectors.append({'市場':market,'產業':name,'主檔':n,'有效':k,'覆蓋率':k/n,'輪動':cls,'前窗相對漲幅':pa-ma,'當窗相對漲幅':pb-mb,'前窗上漲廣度':ba,'當窗上漲廣度':bb,'前窗成交額占比':sa,'當窗成交額占比':sb,'占比變動':delta,'活動共振':active})
        if not new:continue
        for c in cc:
            a,b,va,vb,daily,amt=clean[c]
            if b<=0 or b-mb<.01 or b<pb or daily<=0 or amt<MIN_AMOUNT:continue
            stocks.append({'市場':market,'股票代號':c,'股票名稱':universe[c]['股票名稱'],'產業':name,'輪動':cls,'研究分層':'量價活動共振' if active and vb>va else '價格強勢／活動待確認','當窗原價漲幅':b,'市場相對漲幅':b-mb,'產業相對漲幅':b-pb,'前窗原價漲幅':a,'當日原價漲幅':daily,'三日成交額倍數':vb/va,'當日成交額元':amt,'產業占比變動':delta,'用途':'優先研究／非正式買進'})
    sectors.sort(key=lambda r:(r['輪動']==PENDING,-r.get('占比變動',-1),r['產業']))
    stocks.sort(key=lambda r:(r['研究分層']!='量價活動共振',r['輪動']!=EMERGING,-r['市場相對漲幅'],-r['產業占比變動'],r['股票代號']))
    for i,r in enumerate(stocks,1):r['市場研究序']=i
    return coverage,sectors,stocks

def build(root=ROOT,now=None,*,reader=None):
    from godpick_h206_market_gap import read_quotes
    root=Path(root);now=p.stamp(now or datetime.now(ar.TZ));reader=reader or read_quotes
    out={'version':VERSION,'asof':now.isoformat(),'day':'','expected_day':expected_day(now),'status':'DATA_PENDING','coverage':{},'sectors':[],'rows':[],'errors':[],'basis':BASIS,'trade_authority_changed':False,'weight_multiplier':1.0}
    sig=ar._archive_manifest(root/'data/h190')[1]
    m=p.Market(root,now);out['errors'].extend(m.errors)
    cut=now.date().isoformat() if now.time()>=time(18,15) and m.today_confirmed(now.date().isoformat()) else (now.date()-timedelta(days=1)).isoformat()
    ds=[d for d in m.days if d<=cut][-7:];out['sessions']=ds
    if ds:out['day']=ds[-1]
    if m.errors or len(ds)!=7 or m.span(ds[0],6)!=ds or ds[-1]!=out['expected_day']:
        out['errors'].append('交易日曆缺口、未確認或資料日不新鮮');return out
    masterfile=root/'stock_master_cache.json';raw=masterfile.read_bytes() if masterfile.exists() else None
    master=master_map(read_json(masterfile,[]));
    if not master:out['errors'].append('缺一般股產業主檔');return out
    for market in ar.URLS:
        try:
            qq=[];obs=[]
            for d in ds:
                q,t=reader(root,market,d,now);stamp=p.stamp(t)
                if stamp>now or stamp.date().isoformat()<d:raise ValueError('行情觀測時間不合法')
                qq.append(q);obs.append(stamp.isoformat())
            cov,sec,rr=panel(master,market,qq);out['coverage'][market]={**cov,'觀測時間':obs};out['sectors'].extend(sec);out['rows'].extend(rr)
        except (OSError,ValueError,TypeError,KeyError,IndexError) as e:out['errors'].append(market+' '+type(e).__name__+': '+str(e)[:160])
    # H194 prior membership is a positive-only observation; no claim of newness from absent files.
    try:
        ss,_=p.read_ledger(root);prior=set(ds[-6:-1]);hits=defaultdict(set)
        for (d,mk,c),s in ss.items():
            if d in prior and p.stamp(s['created_at'])<=now and s['tier'] in p.TIERS[:3]:hits[mk,c].add(d)
        for r in out['rows']:
            n=len(hits[r['市場'],r['股票代號']]);r['近五日前三封存命中日']=n;r['研究新鮮度']='曾入研究' if n else '未見命中／不證明首次'
    except (OSError,ValueError,TypeError,KeyError) as e:
        out['errors'].append('H194 '+type(e).__name__)
        for r in out['rows']:r['研究新鮮度']='歷史待核'

    if raw!=(masterfile.read_bytes() if masterfile.exists() else None):raise RuntimeError('H252 master changed; retry')
    if sig!=ar._archive_manifest(root/'data/h190')[1]:raise RuntimeError('H252 archive changed; retry')
    verified=[k for k,v in out['coverage'].items() if v['達標']]
    ready=len(verified)==len(ar.URLS)
    out['status']='RESEARCH_READY' if ready else 'PARTIAL_MARKET' if verified else 'PARTIAL_OR_STALE'
    # Each market is independent. Never claim a full market scan if only one passed.
    for r in out['rows']:r['資料日']=out['day'];r['覆蓋狀態']=out['status']
    for k in ar.URLS:
        if k not in verified:out['errors'].append(k+' 七日共同母體不達標或缺行情')
    out['counts']={'產業':len(out['sectors']),'新興':sum(r['輪動']==EMERGING for r in out['sectors']),'延續':sum(r['輪動']==PERSIST for r in out['sectors']),'退潮':sum(r['輪動']==FADE for r in out['sectors']),'候選':len(out['rows']),'量價活動共振':sum(r['研究分層']=='量價活動共振' for r in out['rows']),'價格強勢／活動待確認':sum(r['研究分層']!='量價活動共振' for r in out['rows'])}
    return out

def from_snapshot(body,day=None,now=None):
    now=p.stamp(now or datetime.now(ar.TZ));r=body.get('h252',{})
    try:
        if r['version']==VERSION and r['trade_authority_changed'] is False and r['day']==body['day']==expected_day(now) and (day is None or str(day)==r['day']) and p.stamp(r['asof'])<=p.stamp(body['asof'])<=now and r['status'] in ('RESEARCH_READY','PARTIAL_MARKET'):
            good={k for k,v in r['coverage'].items() if k in ar.URLS and v['達標'] is True and v['覆蓋率']>=MIN_COVERAGE and v['有效']>=MIN_MARKET}
            if good and (r['status']=='RESEARCH_READY')==(good==set(ar.URLS)) and all(x['市場'] in good and x['資料日']==r['day'] for x in r['rows']):return r
    except (KeyError,ValueError,TypeError,AttributeError):pass
    return {'version':VERSION,'status':'DATA_PENDING','day':r.get('day','') if isinstance(r,dict) else '','rows':[],'sectors':[],'coverage':{},'counts':{},'errors':['缺當期完整 H252 封存或本輪日期不一致'],'basis':BASIS,'trade_authority_changed':False}

def append(wb,r,*,compact=False):
    from godpick_h219_first_review import table
    title='H252_每日主流研究' if compact else '01_主流研究'
    rr=r['rows']
    if compact:
        rr=[{**x,'研究口徑':BASIS,'待核市場':','.join(k for k in ar.URLS if not r['coverage'].get(k,{}).get('達標'))} for m in ar.URLS for x in [y for y in rr if y['市場']==m][:10]]
    s=table(wb,title,rr or [{'狀態':r['status'],'資料日':r['day'],'用途':BASIS,'缺口':r.get('errors',[])}]);
    for col in s.iter_cols():
        if col[0].value in ('當窗原價漲幅','市場相對漲幅','產業相對漲幅','前窗原價漲幅','當日原價漲幅','產業占比變動'):
            for c in col[1:]:c.number_format='0.00%'
    if not compact:
        sector=table(wb,'02_產業輪動',r['sectors'])
        for col in sector.iter_cols():
            if any(t in str(col[0].value) for t in ('漲幅','廣度','占比','覆蓋率')):
                for cell in col[1:]:cell.number_format='0.00%'
        table(wb,'03_市場覆蓋',[{'市場':k,**v} for k,v in r['coverage'].items()]);table(wb,'04_驗收',[{'資料日':r['day'],'狀態':r['status'],'口徑':BASIS,**r.get('counts',{})}]+[{'異常':x} for x in r['errors']])
    return s

def excel(r):
    from openpyxl import Workbook
    w=Workbook();w.remove(w.active);append(w,r);f=io.BytesIO();w.save(f);return f.getvalue()


def render(body):
    import streamlit as st
    import pandas as pd
    r=from_snapshot(body);st.subheader('H252｜每日主流輪動與新興強勢股')
    st.caption(f"{r['day']}｜{r['status']}｜{BASIS}")
    if r['status']!='RESEARCH_READY':st.warning('部分市場或當期證據不足：'+ '；'.join(r.get('errors',[])))
    if r['counts']:st.dataframe(pd.DataFrame([r['counts']]),hide_index=True,use_container_width=True)
    if r['rows']:st.dataframe(pd.DataFrame(r['rows']),hide_index=True,use_container_width=True)
    else:st.info('本輪沒有通過條件的具名研究；不可推論沒有其他強勢股。')
    with st.expander('產業輪動與七日共同母體'):
        if r['sectors']:st.dataframe(pd.DataFrame(r['sectors']),hide_index=True,use_container_width=True)
        st.json(r['coverage'])
    if st.checkbox('產生 H252 每日主流 Excel',key='h252_rotation_export'):
        st.download_button('下載 H252 主流研究',excel(r),'H252_Rotation.xlsx',mime='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
