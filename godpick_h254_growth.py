# -*- coding: utf-8 -*-
"""H254 point-in-time growth, valuation and early-stage research. No trade authority.
Use verified H192 ledgers and H191/H198 full diagnostics, not top-N joins.
Forecast is an H223 scenario, not an actual release or a probability interval.
"""
from collections import Counter
from datetime import datetime
from pathlib import Path
import io, math
import godpick_h190_market_archive as ar
import godpick_h192_financial_growth as fin
import godpick_h191_opportunity_engine as tech
import godpick_h194_performance as perf
import godpick_h198_stage_review as stage
import godpick_h223_growth_scenarios as scenario
import godpick_h232_eps_comparability as eps
from godpick_h252_rotation import expected_day
VERSION='V191-H254-GROWTH'
ROOT=Path(__file__).resolve().parent
BASIS='實際月報、同口徑季度與60日原價技術；情境推估非公告；估值非內在價值；獨立研究非買進'
MIN_COV=.95; MIN_MARKET=100
TIERS=('成長財技共振／同分母EPS','成長財技共振／EPS待核','財報成長／技術未共振或待核','營收成長／獲利待核或未達')

def finite(v):return isinstance(v,(int,float)) and not isinstance(v,bool) and math.isfinite(v)
def positive(v):return finite(v) and v>0

def actual_revenue(rev,now,expected):
    end=max(rev,default=-1); out={'營收實績完整13月':False,'連3月實績成長':None,'近13月實績新高':None,'營收年增實證%':None,'營收比較衝突':False,'去年同期實績元':None,'極端年增待查':False}
    if end<expected or fin.period_end('revenue',end)>=now.date():return out
    vals={i:r.get('revenue_twd') for i,r in rev.items() if positive(r.get('revenue_twd')) and (t:=fin.moment(r.get('available_at'))) and t<=now and fin.period_end('revenue',i)<t.date()}
    for i in range(end-12,end+1):
        if i not in vals:continue
        for j,k in ((i-1,'previous_month_twd'),(i-12,'prior_year_month_twd')):
            if j in vals and rev[i].get(k) is not None and rev[i][k]!=vals[j]:out['營收比較衝突']=True
    if out['營收比較衝突'] or end not in vals:return out
    if end-12 in vals:
        out['去年同期實績元']=vals[end-12];out['營收年增實證%']=fin.yoy(vals[end],vals[end-12]);out['極端年增待查']=out['營收年增實證%']>100
    if all(i in vals for i in range(end-2,end+1)):out['連3月實績成長']=vals[end-2]<vals[end-1]<vals[end]
    if all(i in vals for i in range(end-12,end+1)):
        out['營收實績完整13月']=True;out['近13月實績新高']=vals[end]>max(vals[i] for i in range(end-12,end))
    return out

def technical(r,day,market_ready):
    if not market_ready or r.get('資料日期')!=day or r.get('H198資料日期')!=day:return '待核'
    if r.get('H198階段')==stage.POOLS[3]:return '反證排除'
    c=r.get('H211技術證據',{}); required=('收盤','MA20','MA20前5日','5日漲跌%','20日漲跌%','量比')
    if not all(finite(c.get(k)) for k in required) or min(c['收盤'],c['MA20'],c['MA20前5日'],c['量比'])<=0:return '待核'
    if c['5日漲跌%']>15 or c['20日漲跌%']>30 or c['收盤']/c['MA20']>1.15:return '反證排除'
    if r.get('流動性通過') is True and r.get('H198階段') in stage.POOLS[:3]:return '初期型態成立'
    return '未達初期型態'

def valuation(r):
    # Same-day PE, positive comparable denominator, and >=5 independent peers.
    pe=r.get('官方PE'); ratio=r.get('PE相對同業比'); t=r.get('EPS同分母TTM'); n=r.get('同市場同產業其他同業數',0)
    if r.get('EPS可比性')!=eps.CONSISTENT or not all(finite(x) for x in (pe,ratio,t,n)) or not r.get('PE同交易日') or n<5 or pe<=0 or ratio<=0 or t<=0 or r.get('EPS同比同源') is not True or r.get('三率新鮮') is not True or r.get('EPS新鮮') is not True or r.get('三率季度')!=r.get('EPS季度') or not finite(r.get('累計EPS年增%')):return '估值待核'
    if t>=5 and pe<=15 and ratio<=.8 and positive(r.get('累計EPS年增%')) and r.get('EPS同比同源') is True and r.get('獲利率為正') is True and r.get('三率季度')==r.get('EPS季度'):return '低PE高EPS相對估值'
    return '已核未達估值門檻'

def classify(r,a,t):
    y=a['營收年增實證%']; growth=not a['營收比較衝突'] and finite(y) and y>=10 and (a['連3月實績成長'] is True or a['近13月實績新高'] is True)
    if not growth:return None
    profit=bool(r.get('三率新鮮') is True and r.get('EPS新鮮') is True and r.get('三率季度')==r.get('EPS季度') and r.get('獲利率為正') is True and r.get('連兩季三率年增') is True and positive(r.get('累計EPS')) and positive(r.get('累計EPS年增%')) and r.get('EPS同比同源') is True)
    basis=r.get('EPS可比性')==eps.CONSISTENT and positive(r.get('EPS同分母TTM'))
    if not profit:return TIERS[3]
    if t!='初期型態成立':return TIERS[2]
    return TIERS[0] if basis else TIERS[1]

def build(root=ROOT,now=None):
    root=Path(root);now=perf.stamp(now or datetime.now(ar.TZ));day=expected_day(now)
    from godpick_h220_growth_rotation import source_fingerprint
    sig=source_fingerprint(root);market_sig=ar._archive_manifest(root/'data/h190')[1]
    master=tech.read_json(root/'stock_master_cache.json',[]); identities=tech.master_map(master)
    t=tech.run(root,now=now);data,errors=fin.load_inputs(root);ledger,rejected,conflicts=fin.build_ledgers(data,now)
    # evaluate reconstructs peer ratios using the same audited inputs; no network.
    f=fin.evaluate(master=master,data=data,now=now,market_day=day,errors=errors)
    if not identities:errors.append('缺股票主檔')
    if not t.get('calendar_fresh'):errors.append('H191最新交易日曆核實未通過；不提升技術分層')
    errors.extend('H191 '+str(x)[:120] for x in t.get('archive_errors',[]))
    ti={}
    for x in t.get('diagnostic',[]):
        k=(x['市場'],x['股票代號'])
        if k in ti:raise ValueError('duplicate H191 identity')
        ti[k]=x
    expected_m,_=fin.expected_periods(now);cov={};rows=[];forecasts=[]
    for m in ar.URLS:
        tc=t.get('coverage',{}).get(m,{});n=sum(x['市場']==m for x in identities.values());v=tc.get('valid',0)
        ready=bool(n>=MIN_MARKET and tc.get('total')==n and v/n>=MIN_COV and t.get('calendar_fresh') and t.get('asof')==day and not t.get('archive_errors'))
        cov[m]={'主檔':n,'技術60日有效':v,'技術達標':ready,'營收13月實績':0,'營收實績年增':0,'當期三率':0,'兩季三率可判':0,'當期EPS':0,'同日PE':0,'EPS同分母':0,'完整交集':0,'完整達標':False}
    for r in f['profiles']:
        m,c=r['市場'],r['股票代號']; cv=cov[m]; rev=ledger['revenue',m,c]; a=actual_revenue(rev,now,expected_m);tr=ti.get((m,c),{});ts=technical(tr,day,cv['技術達標']);yl=ledger['ytd',m,c];y=max(yl,default=-1);r['EPS同比同源']=bool(y-4 in yl and y in yl and fin.comparable_series([yl[y],yl[y-4]]) and positive(yl[y-4].get('eps_ytd')));val=valuation(r)
        gates={'營收13月實績':a['營收實績完整13月'],'營收實績年增':a['營收年增實證%'] is not None,'當期三率':r['三率新鮮'],'兩季三率可判':r['連兩季三率年增'] is not None,'當期EPS':r['EPS新鮮'],'同日PE':r['PE同交易日'],'EPS同分母':r['EPS可比性']==eps.CONSISTENT}
        for k,ok in gates.items():cv[k]+=bool(ok)
        cv['完整交集']+=bool(all(gates.values()) and ts!='待核' and val!='估值待核')
        tier=classify(r,a,ts)
        if not tier:continue
        sc,reason=scenario.scenarios(rev,now,expected_m)
        base={'股票代號':c,'股票名稱':r['股票名稱'],'市場':m,'產業':r['產業'],'資料日':day,'研究分層':tier,**a,'營收年月':r['營收年月'],'月營收元':r['月營收元'],'營收可得時間':r['營收可得時間'],'營收來源':r['營收來源'],'三率季度':r['三率季度'],'三率可得時間':r['三率可得時間'],'EPS可得時間':r['EPS可得時間'],'三率來源':r['三率來源'],'EPS來源':r['EPS來源'],'毛利率%':r['毛利率%'],'營益率%':r['營益率%'],'淨利率%':r['淨利率%'],'連兩季三率年增':r['連兩季三率年增'],'EPS季度':r['EPS季度'],'EPS同比同源':r['EPS同比同源'],'累計EPS':r['累計EPS'],'累計EPS年增%':r['累計EPS年增%'],'TTM EPS重建':r['TTM EPS重建'],'EPS同分母TTM':r['EPS同分母TTM'],'EPS可比性':r['EPS可比性'],'同日官方PE':r['官方PE'] if r['PE同交易日'] else None,'PE日期':r['PE日期'],'PE來源':r['PE來源'],'同業PE比':r['PE相對同業比'],'估值狀態':val,'技術狀態':ts,'H198階段':tr.get('H198階段') if cv['技術達標'] else None,'H198反證':tr.get('H198反證') if cv['技術達標'] else None,'H198失效參考':tr.get('H198失效參考') if ts=='初期型態成立' else None,'財技缺口':r['缺口'],'情境狀態':reason,'情境基準超過既有12月高點':any(x['基準超過既有12月高點'] for x in sc) if sc else None,'用途':'獨立研究／非正式買進'}
        rows.append(base);forecasts.extend({**{k:base[k] for k in ('股票代號','股票名稱','市場')},**x} for x in sc)
    for m,cv in cov.items():
        n=cv['主檔'];cv['完整覆蓋率']=cv['完整交集']/n if n else 0;cv['完整達標']=cv['技術達標'] and cv['完整覆蓋率']>=MIN_COV
        if not cv['完整達標']:errors.append(m+' 財技估值共同證據未達95%；候選僅具名研究')
    rows.sort(key=lambda r:(r['市場'],TIERS.index(r['研究分層']),r['技術狀態']=='反證排除',r['估值狀態']!='低PE高EPS相對估值',r['極端年增待查'],-min(r['營收年增實證%'],100),-r['月營收元'],r['股票代號']))
    rank=Counter()
    for r in rows:rank[r['市場']]+=1;r['市場研究序']=rank[r['市場']]
    if sig!=source_fingerprint(root) or market_sig!=ar._archive_manifest(root/'data/h190')[1]:raise RuntimeError('H254 evidence changed; retry')
    status='RESEARCH_READY' if all(x['完整達標'] for x in cov.values()) else 'PARTIAL_EVIDENCE' if rows or any(x['營收實績年增'] for x in cov.values()) else 'DATA_PENDING'
    return {'version':VERSION,'asof':now.isoformat(),'day':day,'status':status,'basis':BASIS,'trade_authority_changed':False,'weight_multiplier':1.0,'coverage':cov,'rows':rows,'forecasts':forecasts,'counts':{'候選':len(rows),**{k:sum(r['研究分層']==k for r in rows) for k in TIERS},'情境筆數':len(forecasts)},'errors':list(dict.fromkeys(errors)),'rejected':rejected,'conflicts':conflicts}

def from_snapshot(body,day=None,now=None):
    now=perf.stamp(now or datetime.now(ar.TZ));r=body.get('h254',{})
    try:
        keys=[(x['市場'],x['股票代號']) for x in r['rows']]
        if r['version']==VERSION and r['day']==body['day']==expected_day(now) and (day is None or r['day']==str(day)) and perf.stamp(r['asof'])<=perf.stamp(body['asof'])<=now and r['trade_authority_changed'] is False and r['weight_multiplier']==1.0 and r['status'] in ('RESEARCH_READY','PARTIAL_EVIDENCE') and len(keys)==len(set(keys)) and set(r['coverage'])==set(ar.URLS) and (r['status']=='RESEARCH_READY')==all(v['完整達標'] is True and v['完整覆蓋率']>=MIN_COV and v['技術達標'] is True for v in r['coverage'].values()) and all(x['資料日']==r['day'] and x['研究分層'] in TIERS and x['用途']=='獨立研究／非正式買進' and x['市場'] in ar.URLS and finite(x['營收年增實證%']) and x['營收年增實證%']>=10 and (x['連3月實績成長'] is True or x['近13月實績新高'] is True) and (x['研究分層'] not in TIERS[:2] or (r['coverage'][x['市場']]['技術達標'] is True and x['技術狀態']=='初期型態成立' and x['連兩季三率年增'] is True and x['EPS同比同源'] is True)) and (x['研究分層']!=TIERS[0] or (x['EPS可比性']==eps.CONSISTENT and positive(x['EPS同分母TTM']))) for x in r['rows']) and all((x['市場'],x['股票代號']) in keys for x in r['forecasts']):return r
    except (KeyError,TypeError,ValueError,AttributeError):pass
    return {'version':VERSION,'day':'','status':'DATA_PENDING','rows':[],'forecasts':[],'coverage':{},'counts':{},'errors':['缺當期H254封存或日期不一致'],'basis':BASIS,'trade_authority_changed':False}

def append(wb,r,*,compact=False):
    from godpick_h219_first_review import table
    rows=r['rows'];name='H254_高成長起漲研究' if compact else '01_成長起漲'
    if compact:rows=[{**x,'證據狀態':r['status']} for m in ar.URLS for x in [y for y in rows if y['市場']==m][:10]]
    s=table(wb,name,rows or [{'狀態':r['status'],'資料日':r['day'],'缺口':r['errors']}])
    if not compact:
        table(wb,'02_營收情境',r['forecasts']);table(wb,'03_證據覆蓋',[{'市場':k,**v} for k,v in r['coverage'].items()]);table(wb,'04_驗收',[{'資料日':r['day'],'狀態':r['status'],'口徑':BASIS,**r['counts']}]+[{'異常':x} for x in r['errors']])
    return s

def excel(r):
    from openpyxl import Workbook
    w=Workbook();w.remove(w.active);append(w,r);f=io.BytesIO();w.save(f);return f.getvalue()

def render(body):
    import streamlit as st
    import pandas as pd
    r=from_snapshot(body);st.subheader('H254｜高成長、三率三升與主升段初期');st.caption(f"{r['day']}｜{r['status']}｜{BASIS}")
    if r['status']!='RESEARCH_READY':st.warning('共同證據尚未完整，僅提供分層研究。')
    st.dataframe(pd.DataFrame([r['counts']]),hide_index=True,use_container_width=True)
    st.dataframe(pd.DataFrame(r['rows']),hide_index=True,use_container_width=True)
    with st.expander('營收情境、來源覆蓋與缺證'):
        st.json(r['coverage']);st.write(r['errors']);st.dataframe(pd.DataFrame(r['forecasts']),hide_index=True,use_container_width=True)
    if st.checkbox('產生 H254 成長研究 Excel',key='h254_export'):st.download_button('下載 H254 成長研究',excel(r),'H254_Growth.xlsx',mime='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
