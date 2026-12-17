"""H260-R4 shared frame boundary: preserve H23 newest-nonblank convention.
Conflicting identity or date evidence fails closed; no clock-derived values.
"""
from __future__ import annotations
import pandas as pd
from datetime import date

PROTECTED={'股票代號','市場別','K線最後交易日','本輪市場最新交易日',
           'H110行情交易日','H110研究資訊截止日','H123研究實際時間',
           'H114行情日期','H106資料日','H105資料日','H99市場資料日',
           '市場資料日期','最新K線日期','資料日','market_date'}
class EvidenceColumnConflict(ValueError):
    pass

def normalize_frame(frame):
    if not isinstance(frame,pd.DataFrame):
        return frame,0
    if frame.columns.is_unique:
        return frame,0
    positions={}
    for i,k in enumerate(frame.columns): positions.setdefault(k,[]).append(i)
    merged={}
    for k,pos in positions.items():
        chosen=frame.iloc[:,pos[-1]].copy()
        for i in reversed(pos[:-1]):
            older=frame.iloc[:,i]
            a=chosen.astype('string').str.strip().fillna('')
            b=older.astype('string').str.strip().fillna('')
            missing=lambda s:s.str.lower().isin(['','nan','nat','none','null','<na>'])
            am,bm=missing(a),missing(b)
            if k in PROTECTED:
                # Compare exact timestamps except date-only fields; normalize
                # equivalent ISO dates but never accept conflicting dates.
                if k=='股票代號':
                    a=a.str.replace(r'\.0$','',regex=True); b=b.str.replace(r'\.0$','',regex=True)
                elif k not in ('市場別','H123研究實際時間'):
                    def norm(s):
                        s=s.str.slice(0,10).str.replace('/','-',regex=False)
                        return s.str.replace(r'^(\d{4})(\d{2})(\d{2})$',r'\1-\2-\3',regex=True)
                    a,b=norm(a),norm(b)
                if bool((~am & ~bm & a.ne(b)).any()):
                    raise EvidenceColumnConflict('CONFLICTING_IDENTITY_OR_DATE_COLUMNS')
            chosen=chosen.where(~am,older)
        merged[k]=chosen
    return pd.DataFrame(merged,index=frame.index),sum(len(p)-1 for p in positions.values())

def normalize_tables(tables):
    out={}; count=0
    for key,frame in (tables or {}).items():
        out[key],n=normalize_frame(frame); count+=n
    return out,count
