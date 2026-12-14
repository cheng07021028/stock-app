"""Read-only evidence triage, not a new trading or prediction model.
Saved audit states are reported as saved, never inferred from weekday counts.
Only public stock identity and bounded diagnostic labels enter the report.
"""
from collections import Counter
from datetime import datetime
from godpick_h250r2_nday import TZ, PERIODS, text, identity
from godpick_h250r9_evidence import saved_nday, effective_identity, decode
from godpick_h250r10_recovery import GAP_FIELDS, VERSION as GAP_VERSION
from godpick_h259r10_sample_truth import outcome
from godpick_h258r22_reference_audit import excluded_from_learning

VERSION = 'H259-R11'
STATES = {'NOT_DUE','IDENTITY_PENDING','CALENDAR_GAP','QUOTE_PENDING','PROOF_PENDING',
          'VERIFIED','READY','NOT_AUDITED','OFFICIAL_RAW_MISMATCH','SCOPE_PENDING'}
PROJECTIONS = ('本輪推薦清單','最新推薦快照','godpick_recommend_list.json')


def audit(rows, *, now=None, limit=500):
    now=now or datetime.now(TZ)
    ids=Counter(text(r.get('record_id')) for r in rows if isinstance(r,dict))
    counts={str(n):Counter() for n in PERIODS}; by_day=Counter(); details=[]
    for i,row in enumerate(rows,1):
        valid=isinstance(row,dict); row=row if valid else {}
        rid=text(row.get('record_id')); ident=identity(row,now) if valid else None
        e=effective_identity(row,now) if ident and ids[rid]==1 else None
        if ident:by_day[ident[3]]+=1
        saved=decode(row.get(GAP_FIELDS[1])); periods=saved.get('periods')
        r13=saved.get('version')==GAP_VERSION and saved.get('audit_revision')=='R13' and isinstance(periods,dict)
        reason='INVALID_ROW' if not valid else 'IDENTITY_PENDING' if not e else 'STALE_REFERENCE' if excluded_from_learning(row) else 'PROJECTION_EXCLUDED' if text(row.get('資料來源')) in PROJECTIONS else None
        result={'序號':i,'股票代號':ident[2] if ident else '', '推薦日期':ident[3] if ident else '', '有效市場':e[1] if e else ''}
        result['交易學習判定']=reason or outcome(row,now=now,legacy=True)[1]
        for n in PERIODS:
            try:v=saved_nday(row,n,now) if not reason else None
            except (ValueError,TypeError,KeyError,AttributeError,OverflowError):v=None
            old=periods.get(str(n)) if r13 else None
            old=old if isinstance(old,str) and old in STATES else None
            if reason:state=reason
            elif v is not None:state='SAVED_PROOF_VALID'
            elif old=='NOT_DUE':state='SAVED_NOT_DUE_RECHECK'
            elif old in ('CALENDAR_GAP','QUOTE_PENDING','IDENTITY_PENDING','PROOF_PENDING'):state='SAVED_'+old
            elif old in ('VERIFIED','READY'):state='SAVED_PROOF_INVALID'
            elif not text(row.get('H250R7_N日原價證據')):state='NO_SAVED_PROOF'
            else:state='PROOF_PENDING_OR_INVALID'
            counts[str(n)][state]+=1
            result[f'T+{n}']=state
        if len(details)<max(0,min(int(limit),500)):details.append(result)
    return {'version':VERSION,'scope':'READ_ONLY_SAVED_EVIDENCE_TRIAGE','input_count':len(rows),
            'publication_day_counts':dict(sorted(by_day.items())),
            'row_status_by_horizon':{n:dict(c) for n,c in counts.items()},
            'rows':details,'displayed_rows':len(details),'truncated':len(details)<len(rows),
            'notice':'保存的 NOT_DUE 為前次鑑識狀態，須重新核對交易日曆；不是當前未到期證明。逐筆狀態不是去重後學習樣本。'}
