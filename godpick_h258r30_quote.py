"""Separate lifecycle valuation; fresh exchange fallback without date rollback."""
from godpick_h258r26_quote_truth import valid_price

def same_day_official(q,day,original_market):
    if not isinstance(q,dict) or not valid_price(q.get('price')) or q.get('date')!=day:return None
    market=q.get('market');source=q.get('source');expected={'上市':'TWSE_OFFICIAL_DAILY_CLOSE','上櫃':'TPEX_OFFICIAL_DAILY_CLOSE'}
    if market!=original_market or source!=expected.get(market) or q.get('time')!='13:30:00':return None
    return (float(q['price']),market,source,day,'13:30:00')

def lifecycle_rows(df):
    import godpick_h250r7_tracking as r
    from godpick_h258r27_evidence import conversion_review
    if df is None or '股票代號' not in df:return []
    rows=df[df['股票代號'].astype(str).isin(['5371','5371.0'])].to_dict('records')
    if not rows:return []
    a=r.load_archive();out=[]
    for row in rows:
        ident=r.identity(row,a.cal.now)
        if not ident:continue
        p=conversion_review(row,a,ident)
        if not p:continue
        out.append({'record_id':ident[0],'股票代號':ident[2],'推薦日期':ident[3],'後續代號':p['successor'],'換股比例':'1:1','估值日期':p['day'],'後續股價（估值）':p.get('successor_close'),'價格報酬估值%':p.get('price_return_pct'),'證據狀態':p['status']})
    return out
