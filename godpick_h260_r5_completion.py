"""H260-R5: evidence-bound normal waiting, never a formal seal or trade grant."""
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure
from datetime import date, datetime, time
from zoneinfo import ZoneInfo
import re

TW = ZoneInfo('Asia/Taipei')
VERSION = 'H260-R5'


def verified_quote_wait(*, reason, verified_day, quote_day, recommendation_day,
                        old_day, old_price, now):
    """Only a retained positive price and the actual last official session can
    excuse a missing newer trade. A stale provider alone is never evidence.
    verified_day is supplied only by Page08's market-matched H190 archive.
    """
    from godpick_h258r26_quote_truth import valid_price
    try:
        if now.tzinfo is None or not valid_price(old_price): return False
        today = now.astimezone(TW).date()
        q, r = date.fromisoformat(quote_day), date.fromisoformat(recommendation_day)
        if not verified_day or verified_day != quote_day or q > r or r > today:
            return False
        if old_day and date.fromisoformat(old_day) > q: return False
        if reason == 'WAIT_NEW_TRADE':
            return True
        # Same-day recommendation before official cutoff: previous verified
        # close is not a new trade. Do not convert arbitrary stale dates.
        return (reason == 'STALE_DATE' and r == today and q < r
                and now.astimezone(TW).time() < time(18, 15))
    except (ValueError, TypeError, AttributeError):
        return False


def quote_wait_only(summary):
    """Require complete, coherent counters; legacy/partial reports stay warnings."""
    keys = ('target','success','fail','actual_failure','waiting_new_trade',
            'verified_waiting_new_trade','preserved_old_price','stale_quote',
            'unverified_date','stale_time','future_quote')
    if not isinstance(summary,dict) or any(type(summary.get(k)) is not int or summary[k] < 0 for k in keys):
        return False
    s=summary
    return bool(s['target']>0 and s['success']+s['fail']==s['target']
                and s['fail']==s['waiting_new_trade']==s['verified_waiting_new_trade']==s['preserved_old_price']>0
                and not any(s[k] for k in ('actual_failure','stale_quote','unverified_date','stale_time','future_quote')))


def research_wait(details):
    """Recognize an actual canonical scan with an explicitly deferred seal.
    This is not the EOD proof and must not be used by sealed_decision().
    """
    if not isinstance(details,dict): return False
    d=details; s=d.get('h138_auto_seal'); c=d.get('execution_context')
    if not isinstance(s,dict) or not isinstance(c,dict): return False
    if (d.get('ok') is not True or d.get('record_integrity_failure') is not False
            or d.get('execution_owner')!='pages/7_股神推薦.py' or c.get('owner')!='07_股神推薦'
            or s.get('confirmed') is not False or s.get('trading_authority') is not False
            or s.get('scan_ok') is not True or s.get('seal_required') is not False
            or s.get('run_id')!=c.get('run_id') or s.get('research_day')!=c.get('run_date')
            or not re.fullmatch(r'[A-Za-z0-9_-]{1,150}',str(c.get('run_id') or ''))):
        return False
    try:
        day=date.fromisoformat(c['run_date']); start=datetime.strptime(c['started_at'],'%Y-%m-%d %H:%M:%S')
        if start.date()!=day: return False
    except (KeyError, ValueError, TypeError): return False
    status=s.get('status'); trigger=c.get('trigger'); eod=s.get('eod_status')
    if status=='MANUAL_RESEARCH_SCAN_EOD_NOT_DUE':
        if trigger!='H258-R21獨立人工14項': return False
    elif status=='SCHEDULED_RESEARCH_SCAN_EOD_NOT_DUE':
        if trigger!='V191中央自動排程': return False
    else: return False
    if eod=='CLOSED_WEEKEND':
        if day.weekday()<5:return False
    elif eod=='CLOSED_HOLIDAY':
        if not is_announced_closed(day):return False
    elif eod=='WAIT_FOR_MARKET_CLOSE':
        if not is_session(day) or start.time()>=time(15):return False
    elif eod=='WAIT_FOR_OFFICIAL_EOD_1815':
        if not is_session(day) or start.time()>=time(18,15):return False
    else: return False
    counts=('universe_count','candidate_count','display_count','record_added')
    if any(type(d.get(k)) is not int or d[k]<0 for k in counts):return False
    if not (d['universe_count']>0 and d['candidate_count']>0):return False
    # Page07's only raw warning is the no-actionable case. Unknown warnings
    # must never be waived, and a zero display cannot have added records.
    if d.get('warning') is True and not (d['display_count']==0 and d['record_added']==0):return False
    if d.get('warning') not in (True,False,None):return False
    return True
