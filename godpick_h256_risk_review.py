# -*- coding: utf-8 -*-
"""H256 read-only independent T+1 calibration and conditional risk geometry.
No broker orders, forecast rewriting, production weights or authority changes.
"""
from collections import Counter, defaultdict
from datetime import datetime, time
from pathlib import Path
import io, math, statistics
import godpick_h190_market_archive as ar
import godpick_h194_performance as p
import godpick_h209_rolling_backtest as bt
import godpick_h255_counterproof as cp

VERSION='V191-H256-RISK-REVIEW'
BASIS='原價三分類與含成本交易情境分開；只審查前瞻封存，不回填機率、不修改H126。'
TRAIN,HOLD=20,10
MIN_TRAIN,MIN_HOLD=100,50
EDGE=.01

def finite(x):return type(x) in (int,float) and math.isfinite(x)
def positive(x):return finite(x) and x>0

def verified(s,o,m,e,now):
    """Evidence must have existed by the corresponding decision/settlement."""
    if not o:return '未結算',None
    try:
        dec=p.stamp(s['created_at']);obs=p.stamp(o['resolved_at'])
        ds=p.confirmed_span(m,s['signal_day'],1,now)
        if m.errors or not ds or o['target_day']!=ds[-1] or not dec<obs<=now or obs.date().isoformat()<ds[-1] or (obs.date().isoformat()==ds[-1] and obs.time()<time(18,15)):return '交易日或時點待核',None
        a,at=e.quote(s['market'],ds[0],s['code']);b,bt_=e.quote(s['market'],ds[1],s['code'])
        if not a or not b or at is None or bt_ is None or at>dec or bt_>obs or not positive(a[4]) or not positive(b[4]):return '行情或觀測時點待核',None
        r=b[4]/a[4]-1
        if not math.isclose(a[4],s['base_close'],rel_tol=1e-9) or not math.isclose(b[4],o['target_close'],rel_tol=1e-9) or not math.isclose(r,o['raw_return'],abs_tol=1e-10) or p.label(r)!=o['label']:return '原價或分類衝突',None
        return 'VERIFIED_RAW',r
    except (KeyError,ValueError,TypeError,OverflowError,OSError):return '證據格式待核',None

def probability(v):return isinstance(v,(list,tuple)) and len(v)==3 and all(finite(x) and 0<=x<=1 for x in v) and abs(sum(v)-1)<1e-9

def calibration(rows,days,now):
    """Last 30 consecutive matured calendar sessions. Missing dates consume slots.
    Train labels must be available BEFORE first holdout decision. Day-balanced loss.
    The proposed vector is train-only, never published as an individual probability.
    """
    # Caller supplies calendar sessions through last independently confirmed close.
    matured=[d for d in days if d<=now.date().isoformat()][:-1]
    fixed=matured[-(TRAIN+HOLD):];out=[]
    by=defaultdict(list)
    for r in rows:by[r['市場']].append(r)
    for market in ar.URLS:
        for tier in p.TIERS:
            g=[r for r in by[market] if r['分級']==tier];v={'市場':market,'分級':tier,'狀態':'DATA_PENDING','封存筆數':len(g),'核實筆數':sum(r['核實']=='VERIFIED_RAW' for r in g),'訓練日':0,'留出日':0,'訓練筆數':0,'留出筆數':0,'影子機率':None,'留出Brier':None,'基準Brier':None,'缺口':'連續30日完整證據不足'}
            out.append(v)
            if len(fixed)!=TRAIN+HOLD:continue
            td,hd=set(fixed[:TRAIN]),set(fixed[TRAIN:]);tr=[r for r in g if r['研究日'] in td];ho=[r for r in g if r['研究日'] in hd]
            if not ho:continue
            cut=min(p.stamp(r['決策時間']) for r in ho)
            good=lambda r,limit:r['核實']=='VERIFIED_RAW' and p.stamp(r['結果時間'])<limit
            a=[r for r in tr if good(r,cut)];h=[r for r in ho if good(r,now)]
            v.update(訓練日=len({r['研究日'] for r in a}),留出日=len({r['研究日'] for r in h}),訓練筆數=len(a),留出筆數=len(h))
            if len(a)!=len(tr) or len(h)!=len(ho) or v['訓練日']!=TRAIN or v['留出日']!=HOLD or len(a)<MIN_TRAIN or len(h)<MIN_HOLD:continue
            if min(Counter(r['方向'] for r in a).get(x,0) for x in p.CLASSES)<10: v['缺口']='三分類訓練樣本不足';continue
            base=[r for r in by[market] if r['研究日'] in td]
            if not base or not all(good(r,cut) for r in base):v['缺口']='同市場基準待核';continue
            convert=lambda rs:[{'label':r['方向'],'signal_day':r['研究日']} for r in rs]
            av=p.distribution(convert(a));bv=p.distribution(convert(base));loss=p.balanced_loss(convert(h),av);baseline=p.balanced_loss(convert(h),bv)
            v.update(留出Brier=loss,基準Brier=baseline,缺口='未優於同市場研究基準')
            if loss+EDGE<baseline:v.update(狀態='SHADOW_REVIEW',影子機率=av,缺口='僅分級研究機率；不發布個股或修改正式預測')
    return out

def risk_geometry(close,anchor,stop,phase):
    """Price geometry only, not a predicted exit or an order. No intraday fill claims."""
    if not all(positive(x) for x in (close,anchor,stop)) or phase not in cp.stage.POOLS[:3]:return None,'缺有效型態或價位'
    if phase==cp.stage.POOLS[0]:return None,'蓄勢尚待盤後確認突破；不以隔日開盤代替確認'
    if not stop<anchor<=close:return None,'突破參考價順序異常'
    lo=max(anchor,close*.99);hi=min(close*1.02,anchor*1.05)
    if lo>hi:return None,'已超過研究追價上限'
    c=bt.COST;n=c['shares'];buy=hi*(1+c['slippage'])*n;initial=buy+bt.fee(buy)
    def exit_net(price):
        gross=price*(1-c['slippage'])*n
        return gross-bt.fee(gross)-gross*c['sell_tax']
    risk=initial-exit_net(stop)
    if risk<=0 or risk/initial>.06:return None,'含成本風險超過6%或價格異常'
    # Solve monotone net exit function; target is required for 2R, not resistance or forecast.
    left,right=hi,hi*2
    if exit_net(right)<initial+2*risk:return None,'無合理算術目標'
    for _ in range(60):
        mid=(left+right)/2
        if exit_net(mid)<initial+2*risk:left=mid
        else:right=mid
    target=math.ceil(right*10000)/10000
    return {'條件開盤下限':lo,'條件開盤上限':hi,'原失效參考':stop,'2R所需原價':target,'最差上限進場模型成本':initial,'模型風險金額':risk,'模型風險%':risk/initial*100,'跳空低於失效2%模型損失%':(initial-exit_net(stop*.98))/initial*100,'用途':'研究情境；非委託價、非目標預測、非最大損失'},'CONDITIONAL_RESEARCH'

def pending(day='',asof='',reason='缺H256封存'):
    return {'version':VERSION,'day':day,'asof':asof,'status':'DATA_PENDING','basis':BASIS,'counts':{},'models':[],'rows':[],'plans':[],'errors':[reason],'trade_authority_changed':False}

def build(root,body,now=None):
    now=p.stamp(now or datetime.now(ar.TZ));day=body.get('day','');out=pending(day,now.isoformat());out['errors']=[]
    if day!=cp.rotation.expected_day(now) or p.stamp(body['asof'])>now:return pending(day,now.isoformat(),'H206資料日待核')
    m=p.Market(root,now);e=bt.Evidence(root,m,now);ss,oo=p.read_ledger(root)
    for k,s in sorted(ss.items()):
        if p.stamp(s['created_at'])>now:continue
        o=oo.get((*k,1));state,r=verified(s,o,m,e,now);prob=s['forecast'] if probability(s['forecast']) else None
        trade={'status':'原價未核實／不模擬'}
        if state=='VERIFIED_RAW':
            if s['tier'] not in p.TIERS[:3]:trade={'status':'觀察級不模擬'}
            else:
                trade=bt.trade(s,p.confirmed_span(m,s['signal_day'],1,now),e)
                if trade.get('status')=='VALID_CASH_MODEL':
                    try:
                        when=p.stamp(trade['resolved_at']);v=trade['net_return']
                        if not (p.stamp(s['created_at'])<when<=now and finite(v) and v>-1):raise ValueError('trade timing')
                    except (KeyError,ValueError,TypeError):trade={'status':'模型淨績效時點或數值異常'}
        out['rows'].append({'研究日':s['signal_day'],'市場':s['market'],'股票代號':s['code'],'股票名稱':s['name'],'分級':s['tier'],'下一交易日已到期':bool(p.confirmed_span(m,s['signal_day'],1,now)), '決策時間':s['created_at'],'結果時間':o['resolved_at'] if state=='VERIFIED_RAW' else None,'核實':state,'原價報酬':r,'方向':p.label(r) if r is not None else None,'原封存機率':prob,'原封存Brier':p.brier(prob,p.label(r)) if prob is not None and r is not None else None,'開盤收盤模型狀態':trade['status'],'模型淨報酬':trade.get('net_return') if trade['status']=='VALID_CASH_MODEL' else None})
    sessions=[d for d in m.days if d<now.date().isoformat() or (now.time()>=time(18,15) and m.today_confirmed(d))]
    window=sessions[-(TRAIN+HOLD+1):]
    calendar_ok=bool(len(window)==TRAIN+HOLD+1 and m.span(window[0],TRAIN+HOLD)==window and not m.errors)
    out['models']=calibration(out['rows'],window if calendar_ok else [],now)
    h=cp.from_snapshot(body,day=day,now=now)
    for x in h['rows']:
        if x['研究分流'] not in cp.STATES[:2]:continue
        a,at=e.quote(x['市場'],day,x['股票代號']);px=x.get('H256收盤參考');anchor=x.get('H256箱頂參考')
        plan=None;status='當日原價或技術來源待核'
        if not m.errors and x['同日技術有效'] is True and a and at is not None and at<=p.stamp(body['asof']) and positive(px) and math.isclose(a[4],px,rel_tol=1e-9):plan,status=risk_geometry(px,anchor,x.get('失效參考'),x.get('H198階段'))
        if plan and day<now.date().isoformat() and now.time()>=time(9):status='AFTER_OPEN_GEOMETRY'
        out['plans'].append({**{k:x[k] for k in ('市場','股票代號','股票名稱','研究分流')},'資料日':day,'狀態':status,**(plan or {}),'開盤前條件':'只適用資料日之後首個交易日開盤前複核；若已開盤不得沿用為即時訊號。需確認除權息、合法跳動單位、有效報價及流動性；超出區間或價格鎖死不假設成交；失效價不保證成交'})
    rr=out['rows'];mature=[r for r in rr if r['核實']=='VERIFIED_RAW'];f=[r for r in mature if r['原封存Brier'] is not None];net=[r['模型淨報酬'] for r in rr if r['模型淨報酬'] is not None];eligible=sum(r['分級'] in p.TIERS[:3] and r['下一交易日已到期'] for r in rr)
    out['counts']={'前瞻封存':len(rr),'核實T+1':len(mature),'方向統計':dict(Counter(r['方向'] for r in mature)),'有效原封存機率':len(f),'含成本應核實':eligible,'含成本已核實':len(net),'含成本模型狀態':dict(Counter(r['開盤收盤模型狀態'] for r in rr)),'完整母體模型淨均值':statistics.mean(net) if eligible and len(net)==eligible else None,'完整母體模型淨勝率':sum(v>0 for v in net)/len(net) if eligible and len(net)==eligible else None,'影子通過':sum(r['狀態']=='SHADOW_REVIEW' for r in out['models']),'進場複核':len(out['plans']),'條件式情境':sum(r['狀態']=='CONDITIONAL_RESEARCH' for r in out['plans']),'開盤後幾何研究':sum(r['狀態']=='AFTER_OPEN_GEOMETRY' for r in out['plans'])}
    if len(net)<eligible:out['errors'].append('含成本績效母體未完整核實；不報整體淨勝率')
    if not f:out['errors'].append('無成熟原封存機率；不得推論預測準確率')
    if not out['counts']['影子通過']:out['errors'].append('無通過獨立時序留出模型')
    if not out['plans']:out['errors'].append('H255無當期優先研究候選；不產生進場情境')
    if m.errors:out['errors'].append('官方行情封存異常')
    out['status']='SHADOW_REVIEW' if out['counts']['影子通過'] and not m.errors else 'PARTIAL_EVIDENCE' if rr else 'DATA_PENDING'
    return out

def from_snapshot(body,now=None):
    now=p.stamp(now or datetime.now(ar.TZ));r=body.get('h256',{})
    try:
        if r['version']==VERSION and r['trade_authority_changed'] is False and r['day']==body['day']==cp.rotation.expected_day(now) and p.stamp(r['asof'])==p.stamp(body['asof'])<=now and all(isinstance(r[k],list) for k in ('models','rows','plans','errors')):return r
    except (KeyError,ValueError,TypeError):pass
    return pending()

def excel(r):
    from openpyxl import Workbook
    from godpick_h219_first_review import table
    w=Workbook();w.remove(w.active)
    table(w,'01_主管摘要',[{'資料日':r['day'],'狀態':r['status'],'口徑':BASIS,**r['counts'],'缺口':r['errors']}]);table(w,'02_機率校準',r['models']);table(w,'03_條件風險',r['plans']);table(w,'04_逐筆核實',r['rows']);f=io.BytesIO();w.save(f);return f.getvalue()

def render(body):
    import streamlit as st
    import pandas as pd
    r=from_snapshot(body);st.subheader('H256｜隔日機率與條件風險審查');st.caption(f"{r['day']}｜{r['status']}｜{BASIS}");st.write(r['counts'])
    st.warning('情境價位不是合法委託價；不提供即時開盤判定，不得當作當前可成交指令。')
    for error in r['errors']:st.warning(error)
    st.dataframe(pd.DataFrame(r['models']),hide_index=True,use_container_width=True)
    st.dataframe(pd.DataFrame(r['plans']),hide_index=True,use_container_width=True)
    with st.expander('逐筆原封存機率與獨立核實'):st.dataframe(pd.DataFrame(r['rows']),hide_index=True,use_container_width=True)
    st.download_button('下載 H256 風險研究',excel(r),'H256_RiskReview.xlsx',mime='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',key='h256_excel')
