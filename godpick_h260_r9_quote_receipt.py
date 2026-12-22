"""Whitelisted persistence diagnostics: no remote responses or secrets in receipts."""
import re

CODES = frozenset({'VERIFIED','REPORT_MISSING','AUTHORITY_CONFLICT','IDENTITY_CONFLICT','PATCH_INVALID','CHRONOLOGY_REJECTED','RATE_LIMIT','PERMISSION','REMOTE_UNCONFIRMED','LOCAL_UNCONFIRMED','UNKNOWN'})

def persistence_receipt(report, save_ok):
    r=report if isinstance(report,dict) else {}
    flags={k:r.get(k) is True for k in ('local_ok','github_ok','permanent_ok','github_pending')}
    text=' '.join(str(r.get(k) or '')[:1200] for k in ('local_message','github_message')).lower()
    if save_ok and all(flags[k] for k in ('local_ok','github_ok','permanent_ok')) and not flags['github_pending']: code='VERIFIED'
    elif not r:code='REPORT_MISSING'
    elif flags['github_ok'] and flags['permanent_ok'] and not flags['local_ok']:code='LOCAL_UNCONFIRMED'
    elif any(t in text for t in ('rate_limit','rate limit','http 429')):code='RATE_LIMIT'
    elif any(t in text for t in ('permission_denied','auth_invalid','http 401','http 403','token 未設定','權限不足')):code='PERMISSION'
    elif any(t in text for t in ('quote_identity_mismatch','原始推薦識別','quote_id_invalid','quote_id_set_changed','record_id 缺失')):code='IDENTITY_CONFLICT'
    elif 'quote_chronology_rejected' in text:code='CHRONOLOGY_REJECTED'
    elif any(t in text for t in ('quote_patch_missing','quote_count_mismatch')):code='PATCH_INVALID'
    elif any(t in text for t in ('權威檔已被','revision 回退','版本衝突','quote_base_missing','修改既有紀錄必須提供原始權威簽章')):code='AUTHORITY_CONFLICT'
    elif any(t in text for t in ('未確認','未提交','未通過','transport_unconfirmed')) or flags['github_pending']:code='REMOTE_UNCONFIRMED'
    else:code='UNKNOWN'
    match=re.search(r'\bhttp ([1-5]\d\d)\b',text)
    return {'status':code,**flags,'http_status':int(match[1]) if match else 0}

def receipt_text(r):
    r=r if isinstance(r,dict) else {}
    code=r.get('status'); code=code if isinstance(code,str) and code in CODES else 'UNKNOWN'
    flags=' '.join(f'{k} {int(r.get(k) is True)}' for k in ('local_ok','github_ok','permanent_ok','github_pending'))
    http=r.get('http_status'); http=f' HTTP_{http}' if type(http) is int and 100<=http<=599 else ''
    return f'H260R9 PRICE_SAVE {code} {flags}{http}'

def quote_issue_text(summary):
    """Public code/date and fixed reason only; never raw provider messages."""
    s=summary if isinstance(summary,dict) else {}
    allowed={'NO_VALID_PRICE','DATE_UNVERIFIED','FUTURE_QUOTE','STALE_DATE','STALE_TIME','OFFICIAL_CLOSE_MISSING','WAIT_NEW_TRADE','UNKNOWN'}
    items=[]
    for row in (s.get('issue_samples') or [])[:12]:
        if not isinstance(row,dict):continue
        code=str(row.get('股票代號') or '')
        if not re.fullmatch(r'[0-9]{4,6}',code):continue
        reason=row.get('reason_code');reason=reason if reason in allowed else 'UNKNOWN'
        day=str(row.get('行情日期') or '')
        day=day if re.fullmatch(r'\d{4}-\d{2}-\d{2}',day) else 'UNKNOWN'
        items.append(f'{code}:{reason}:{day}')
    return 'H260R15 QUOTE_GAP '+(','.join(dict.fromkeys(items)) or 'UNIDENTIFIED') if s.get('fail',0)>0 else ''


def retry_class(r):
    if not isinstance(r,dict):return None
    return {'AUTHORITY_CONFLICT':'AUTHORITY_CONFLICT','IDENTITY_CONFLICT':'AUTHORITY_CONFLICT','RATE_LIMIT':'REMOTE_RATE_LIMIT','PERMISSION':'PERMISSION','REMOTE_UNCONFIRMED':'DURABILITY_ONLY','LOCAL_UNCONFIRMED':'DURABILITY_ONLY','PATCH_INVALID':'CODE_ENV','CHRONOLOGY_REJECTED':'EVIDENCE_PENDING','REPORT_MISSING':'UNKNOWN','UNKNOWN':'UNKNOWN'}.get(r.get('status'))
