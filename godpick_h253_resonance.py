# -*- coding: utf-8 -*-
"""H253: independent, evidence-gated resilience and ownership research.
No change to formal recommendation, authorization or weights. A market-wide
median is NOT an index; TDCC bracket concentration is NOT investor identity.
"""
from collections import Counter
from datetime import datetime, date, time, timedelta
from pathlib import Path
import statistics as st
import io, math
import godpick_h190_market_archive as ar
import godpick_h194_performance as p
import godpick_h123_flow_provenance as flow
import godpick_h124_ownership_flow as own
from godpick_h191_opportunity_engine import master_map, read_json
from godpick_h252_rotation import expected_day, valid, MIN_COVERAGE, MIN_MARKET, MIN_AMOUNT
ROOT=Path(__file__).resolve().parent
VERSION='V191-H253-RESILIENCE-OWNERSHIP'
BASIS='六交易日共同母體／五日原價；普跌=市場個股中位數≤-1%且下跌廣度≥60%，非加權指數；法人五日官方逐筆；TDCC第15級三期集中及股數，非特定大戶買進；現行主檔非歷史成分；非正式買進'
FULL='抗跌＋法人＋集中共振'; TWO='抗跌＋法人'; HOLDER='抗跌＋集中'; WATCH='抗跌／籌碼待證'; NO='抗跌／籌碼未共振'; SINGLE='單次抗跌追蹤／不列正式共振'


def price_panel(master,market,quotes,days):
    universe={c:r for c,r in master.items() if r['市場']==market}; n=len(universe)
    clean={}; bad=0; jump=0
    common=set(universe).intersection(*(q.keys() for q in quotes)) if len(quotes)==6 else set()
    for c in sorted(common):
        seq=[q[c] for q in quotes]
        if not all(valid(x) for x in seq):bad+=1;continue
        rr=[b[0]/a[0]-1 for a,b in zip(seq,seq[1:])]
        if any(abs(x)>.15+1e-12 for x in rr):jump+=1;continue
        clean[c]=(rr,seq[-1][1])
    k=len(clean);cov={'主檔':n,'六日共同':len(common),'異常價跳':jump,'格式異常':bad,'有效':k,'覆蓋率':k/n if n else 0,'達標':bool(n and k>=MIN_MARKET and k/n>=MIN_COVERAGE)}
    if not cov['達標']:return cov,[],clean,[]
    daily=[]; weak=[]
    for i,d in enumerate(days[1:]):
        xs=[r[0][i] for r in clean.values()]; med=st.median(xs); breadth=sum(x<0 for x in xs)/k
        w=med<=-.01+1e-12 and breadth>=.6
        daily.append({'交易日':d,'市場':market,'市場原價中位數':med,'下跌比例':breadth,'普跌':w,'口徑':'一般股共同母體，非指數'})
        if w:weak.append(i)
    rows=[]
    for c,(rr,amount) in clean.items():
        if not weak or amount<MIN_AMOUNT or rr[-1]<-.01-1e-12:continue
        rel=[rr[i]-daily[i]['市場原價中位數'] for i in weak]
        nonnegative=sum(rr[i]>=-1e-12 for i in weak)
        same=4 in weak and rr[-1]>=-1e-12 and rel[-1]>=.02-1e-12
        sustained=len(weak)>=2 and nonnegative*3>=2*len(weak) and min(rel)>0 and sum(rel)>=.02-1e-12
        # A prior single stress event is an independent watch tier, never full resonance.
        last=weak[-1]; single=(len(weak)==1 and last<4 and rr[last]>=-1e-12 and rel[-1]>=.02-1e-12 and math.prod(1+x for x in rr[last:])>=1-1e-12)
        if not(same or sustained or single):continue
        rows.append({'市場':market,'股票代號':c,'股票名稱':universe[c]['股票名稱'],'產業':universe[c]['產業'],'抗跌類型':'當日及多日' if same and sustained else '當日普跌抗跌' if same else '多日普跌抗跌' if sustained else '單次普跌後追蹤','普跌日數':len(weak),'普跌不跌日數':nonnegative,'普跌相對差合計pp':100*sum(rel),'當日原價漲跌pp':100*rr[-1],'當日相對差pp':100*(rr[-1]-daily[-1]['市場原價中位數']),'當日成交額元':amount,'用途':'獨立研究／非正式買進'})
    return cov,daily,clean,rows


def visible_flows(evidence,market,days,now):
    out={}
    for d in days:
        v=evidence.get(d)
        if not v or v.get('trade_date')!=d or v.get('source')!=market:continue
        if p.stamp(v['first_observed_at'])>now:continue
        if len(v['stocks'])<({'TWSE':500,'TPEX':350}[market]):continue
        if market=='TPEX' and v.get('schema_map',{}).get('foreign') not in own.TPEX_FIELDS['foreign'][:-1]:continue
        out[d]=v
    return out


def flow_row(c,market,days,ev,now):
    if market=='TWSE':v=flow.assess_flow(code=c,market='上市',evidence_days=ev,info_cutoff=now.isoformat(),official_sessions=days,preverified=True)
    else:v=own.assess_tpex(code=c,evidence=ev,sessions=days,cutoff=now.isoformat(),preverified=True)
    return {'法人狀態':v['H123法人實證狀態'],'外資連買天數':v.get('H123外資連買天數'),'投信連買天數':v.get('H123投信連買天數'),'五日法人股數':v.get('H123近5日法人合計股數'),'法人證據':v.get('H123來源雜湊'),'法人原因':v['H123法人實證原因']}


def visible_weeks(evidence,day,now):
    # Do not mix in observations with a report period after the price session.
    known=sorted((d,v) for d,v in evidence.items() if d<=day and v.get('trade_date')==d and v.get('source')=='TDCC' and p.stamp(v['first_observed_at'])<=now)[-3:]
    if len(known)!=3:return []
    ds=[date.fromisoformat(d) for d,_ in known]
    if (date.fromisoformat(day)-ds[-1]).days>9 or (now.date()-ds[-1]).days>14 or any(not 6<=(b-a).days<=9 for a,b in zip(ds,ds[1:])):return []
    return known


def holder_row(c,weeks):
    out={'集中狀態':'PENDING_EVIDENCE','集保最新週':weeks[-1][0] if weeks else None,'集保兩週變化pp':None,'集保第15級持股%':None,'集保證據':None,'集中原因':'三期相鄰且可見的TDCC官方週報不足'}
    if len(weeks)!=3:return out
    xs=[v['stocks'].get(c) for _,v in weeks]
    if not all(xs):out['集中原因']='個股缺三期第15級／總計';return out
    pct=[x['bracket15_pct'] for x in xs]; holdings=[x['over_1000_lots_bracket_shares'] for x in xs]; total=[x['total_custody_shares'] for x in xs]
    delta=[b-a for a,b in zip(pct,pct[1:])]
    stable=all(abs(b/a-1)<=.01+1e-12 for a,b in zip(total,total[1:]))
    out.update({'集保兩週變化pp':round(pct[-1]-pct[0],5),'集保第15級持股%':pct[-1],'集保證據':flow.digest([v['evidence_sha256'] for _,v in weeks]),'集中狀態':'VERIFIED_NOT_RISING','集中原因':'連續集中及股數增加條件未全通過'})
    if not stable:out.update({'集中狀態':'PENDING_EVIDENCE','集中原因':'集保總股數變化超過1%，須核對股本／庫存變動'});return out
    if min(delta)>=.05-1e-10 and all(b>a for a,b in zip(holdings,holdings[1:])):out.update({'集中狀態':'VERIFIED_RISING','集中原因':'兩次相鄰週第15級比例與股數同步增加；非特定大戶身分'})
    return out


def grade(f,h,kind=None):
    if kind=='單次普跌後追蹤':return SINGLE
    a=f=='PROVEN_FLOW';b=h=='VERIFIED_RISING'
    return FULL if a and b else TWO if a else HOLDER if b else WATCH if 'PENDING_EVIDENCE' in (f,h) else NO


def build(root=ROOT,now=None,*,reader=None):
    from godpick_h206_market_gap import read_quotes
    root=Path(root);now=p.stamp(now or datetime.now(ar.TZ));reader=reader or read_quotes
    out={'version':VERSION,'asof':now.isoformat(),'day':'','expected_day':expected_day(now),'status':'DATA_PENDING','coverage':{},'daily':[],'rows':[],'counts':{},'errors':[],'basis':BASIS,'trade_authority_changed':False,'weight_multiplier':1.0}
    sig=ar._archive_manifest(root/'data/h190')[1];m=p.Market(root,now)
    cut=now.date().isoformat() if now.time()>=time(18,15) and m.today_confirmed(now.date().isoformat()) else (now.date()-timedelta(days=1)).isoformat()
    ds=[d for d in m.days if d<=cut][-6:];out['sessions']=ds
    if ds:out['day']=ds[-1]
    if m.errors or len(ds)!=6 or m.span(ds[0],5)!=ds or ds[-1]!=out['expected_day']:
        out['errors']=['交易日曆缺口、未確認或資料日不新鮮',*m.errors];return out
    mf=root/'stock_master_cache.json';raw=mf.read_bytes() if mf.exists() else None;master=master_map(read_json(mf,[]))
    if not master:out['errors'].append('缺一般股主檔');return out
    # Readers replay and verify sealed official raw evidence once per source.
    try:weeks=visible_weeks(own.load_captures(root,'TDCC'),ds[-1],now)
    except (ValueError,OSError,TypeError,KeyError) as e:weeks=[];out['errors'].append('TDCC證據待核：'+type(e).__name__)
    out['tdcc_weeks']=[d for d,_ in weeks]
    for market in ar.URLS:
        try:
            qq=[];obs=[]
            for d in ds:
                q,t=reader(root,market,d,now);ts=p.stamp(t)
                if ts>now or ts.date().isoformat()<d:raise ValueError('行情觀測時間不合法')
                qq.append(q);obs.append(ts.isoformat())
            cov,daily,clean,rows=price_panel(master,market,qq,ds);out['daily'].extend(daily);out['coverage'][market]=cov;cov['觀測時間']=obs
            # H117 official TAIEX only; never substitute median or stale snapshot.
            for drow in daily:
                i=ds.index(drow['交易日']); a=m.index(ds[i-1]) if market=='TWSE' else None; b=m.index(ds[i]) if market=='TWSE' else None
                drow['官方指數漲跌%']=100*(b/a-1) if a and b else None;drow['指數證據']='H117 TAIEX' if a and b else '待同市場官方指數'
        except (OSError,ValueError,TypeError,KeyError,IndexError) as e:out['errors'].append(market+' 行情待核：'+type(e).__name__);continue
        try:
            ev=flow.evidence_by_day(root,max_dates=10) if market=='TWSE' else own.load_captures(root,'TPEX',max_periods=10)
            ev=visible_flows(ev,market,ds[1:],now)
        except (OSError,ValueError,TypeError,KeyError) as e:ev={};out['errors'].append(market+' 法人證據待核：'+type(e).__name__)
        # Count only fully verified five-day rows and comparable three-week rows.
        fs=set.intersection(*(set(v['stocks']) for v in ev.values())) if len(ev)==5 else set()
        hs=set.intersection(*(set(v['stocks']) for _,v in weeks)) if len(weeks)==3 else set()
        hs={c for c in hs&set(clean) if holder_row(c,weeks)['集中狀態']!='PENDING_EVIDENCE'}
        denom=cov['主檔'];cov.update({'法人已核日':sorted(ev),'法人五日有效':len(fs&set(clean)),'集中三期有效':len(hs),'法人覆蓋率':len(fs&set(clean))/denom if denom else 0,'集中覆蓋率':len(hs)/denom if denom else 0,'共同籌碼覆蓋率':len(fs&hs)/denom if denom else 0})
        # Existing H123/H124 fail closed across weekdays without holiday evidence.
        # Coverage must use the same gate, rather than claiming completeness from file existence.
        for a,b in zip(ds[1:],ds[2:]):
            nxt=date.fromisoformat(a)+timedelta(days=1)
            while nxt.weekday()>=5:nxt+=timedelta(days=1)
            if nxt.isoformat()!=b:cov.update({'法人五日有效':0,'法人覆蓋率':0,'共同籌碼覆蓋率':0});break
        cov['完整達標']=cov['達標'] and cov['共同籌碼覆蓋率']>=MIN_COVERAGE
        if not cov['達標']:
            out['errors'].append(market+' 六日共同母體不達標')
            if len(ev)!=5:out['errors'].append(market+' 缺完整五日法人證據')
            continue
        if not cov['完整達標']:out['errors'].append(market+' 法人或集中證據覆蓋未達標')
        for r in rows:
            c=r['股票代號'];f=flow_row(c,market,ds[1:],ev,now);h=holder_row(c,weeks);r.update(f);r.update(h);r['研究分層']=grade(r['法人狀態'],r['集中狀態'],r['抗跌類型']);r['資料日']=ds[-1]
        ranks={FULL:0,TWO:1,HOLDER:2,WATCH:3,NO:4,SINGLE:5}
        rows.sort(key=lambda r:(ranks[r['研究分層']],-r['普跌相對差合計pp'],-r['當日成交額元'],r['股票代號']))
        for i,r in enumerate(rows,1):r['市場研究序']=i
        out['rows'].extend(rows)
    if raw!=(mf.read_bytes() if mf.exists() else None) or sig!=ar._archive_manifest(root/'data/h190')[1]:raise RuntimeError('H253 data changed; retry')
    good={k for k,v in out['coverage'].items() if v['達標']};full={k for k,v in out['coverage'].items() if v['完整達標']}
    out['status']='RESEARCH_READY' if full==set(ar.URLS) else 'PARTIAL_EVIDENCE' if good else 'DATA_PENDING'
    out['counts']={'候選':len(out['rows']),**{k:sum(r['研究分層']==k for r in out['rows']) for k in (FULL,TWO,HOLDER,WATCH,NO,SINGLE)}}
    return out


def from_snapshot(body,day=None,now=None):
    now=p.stamp(now or datetime.now(ar.TZ));r=body.get('h253',{})
    try:
        if r['version']==VERSION and r['trade_authority_changed'] is False and r['weight_multiplier']==1.0 and r['day']==body['day']==expected_day(now) and (day is None or r['day']==str(day)) and p.stamp(r['asof'])<=p.stamp(body['asof'])<=now and r['status'] in ('RESEARCH_READY','PARTIAL_EVIDENCE'):
            good={k for k,v in r['coverage'].items() if k in ar.URLS and v['達標'] is True and v['覆蓋率']>=MIN_COVERAGE and v['有效']>=MIN_MARKET}
            full={k for k in good if r['coverage'][k]['完整達標'] is True and r['coverage'][k]['共同籌碼覆蓋率']>=MIN_COVERAGE}
            keys=[(x['市場'],x['股票代號']) for x in r['rows']]
            if good and len(keys)==len(set(keys)) and (r['status']=='RESEARCH_READY')==(full==set(ar.URLS)) and all(x['市場'] in good and x['資料日']==r['day'] and x['研究分層']==grade(x['法人狀態'],x['集中狀態'],x['抗跌類型']) and (x['法人狀態']!='PROVEN_FLOW' or x['法人證據']) and (x['集中狀態']!='VERIFIED_RISING' or x['集保證據']) for x in r['rows']):return r
    except (KeyError,TypeError,ValueError,AttributeError):pass
    return {'version':VERSION,'day':r.get('day','') if isinstance(r,dict) else '','status':'DATA_PENDING','rows':[],'daily':[],'coverage':{},'counts':{},'errors':['缺當期 H253 核實封存或本輪日期不一致'],'basis':BASIS,'trade_authority_changed':False}


def append(wb,r,*,compact=False):
    from godpick_h219_first_review import table
    rows=r['rows'];title='H253_抗跌籌碼研究' if compact else '01_抗跌籌碼'
    if compact:rows=[{**x,'證據狀態':r['status'],'口徑':BASIS} for m in ar.URLS for x in [y for y in rows if y['市場']==m][:10]]
    sheet=table(wb,title,rows or [{'狀態':r['status'],'資料日':r['day'],'口徑':BASIS,'缺口':r['errors']}])
    if not compact:
        table(wb,'02_普跌日',r['daily']);table(wb,'03_來源覆蓋',[{'市場':k,**v} for k,v in r['coverage'].items()]);table(wb,'04_驗收',[{'資料日':r['day'],'狀態':r['status'],'口徑':BASIS,**r['counts']}]+[{'異常':x} for x in r['errors']])
    return sheet


def excel(r):
    from openpyxl import Workbook
    w=Workbook();w.remove(w.active);append(w,r);f=io.BytesIO();w.save(f);return f.getvalue()


def render(body):
    import streamlit as s
    import pandas as pd
    r=from_snapshot(body);s.subheader('H253｜普跌抗跌、法人連買與大戶集中研究');s.caption(f"{r['day']}｜{r['status']}｜{BASIS}")
    if r['status']!='RESEARCH_READY':s.warning('部分證據不足：'+'；'.join(r['errors']))
    if r['counts']:s.dataframe(pd.DataFrame([r['counts']]),hide_index=True,use_container_width=True)
    if r['rows']:s.dataframe(pd.DataFrame(r['rows']),hide_index=True,use_container_width=True)
    else:s.info('無通過抗跌研究條件的具名股票；不可推論不存在其他抗跌股。')
    with s.expander('普跌日期及官方證據覆蓋'):
        if r['daily']:s.dataframe(pd.DataFrame(r['daily']),hide_index=True,use_container_width=True)
        s.json(r['coverage'])
    if s.checkbox('產生 H253 抗跌籌碼 Excel',key='h253_export'):s.download_button('下載 H253 抗跌籌碼研究',excel(r),'H253_Resonance.xlsx',mime='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
