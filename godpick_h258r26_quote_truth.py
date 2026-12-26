"""R26: bounded, read-only latest official close backup and quote chronology.
A historical close is never assigned today's date; market collisions fail closed.
No network, no changes to historical recommendation identity or quote archives.
"""
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure
from datetime import date, datetime, time
import math
from pathlib import Path

VERSION = 'H258R26'


def valid_price(value):
    try:
        return not isinstance(value, bool) and math.isfinite(float(value)) and float(value)>0
    except (ValueError, TypeError, OverflowError):
        return False


def official_backup(*, now=None, root=None):
    """Load only the latest *calendar-verified* completed day's official rows.
    Both full-market archives must validate before cross-market code resolution.
    The H190 data are raw unadjusted, not a claim of today's intraday price.
    """
    from godpick_h190_market_archive import ROOT,TZ,quote_rows,URLS
    from godpick_h258_calendar import status
    now=now or datetime.now(TZ)
    if now.tzinfo is None:return {},'CLOCK_UNVERIFIED'
    now=now.astimezone(TZ);root=Path(root or ROOT)
    try:
        cal=status(root,now)
        if not cal.get('ready'):return {},cal.get('reason','CALENDAR_UNVERIFIED')
        day=cal['latest'];out={};collisions=set()
        if day>now.date().isoformat():return {},'FUTURE_SESSION'
        for market in URLS:
            rows=quote_rows(root,market,day,now)
            if not rows:return {},'OFFICIAL_MARKET_MISSING'
            for code,(r,obs) in rows.items():
                if code in out:collisions.add(code);continue
                if not valid_price(r[4]):continue
                out[code]=(float(r[4]),'上市' if market=='TWSE' else '上櫃',f'{market}_OFFICIAL_DAILY_CLOSE_H190',day,'13:30:00')
        for code in collisions:out.pop(code,None)
        return out,'VERIFIED'
    except (OSError,ValueError,TypeError,KeyError,IndexError,OverflowError):
        return {},'OFFICIAL_ARCHIVE_UNVERIFIED'


def prefer_official(quote, official, today, *, now_time=""):
    """Prefer exact completed official close over older/unknown quote, never a
    previous close over a newer actual dated quote. Same-day post-close trades
    with a later timestamp are not overwritten by the standard close.
    """
    if not official or not valid_price(official[0]) or not official[3] or official[3]>today:return quote,False
    if official[3]==today and now_time and (not official[4] or official[4]>now_time):return quote,False
    if (not valid_price(quote[0]) or not quote[3] or quote[3]>today or (quote[3]==today and now_time and quote[4] and quote[4]>now_time) or quote[3]<official[3]
        or (quote[3]==official[3] and (not quote[4] or quote[4]<=official[4]))):
        return official,True
    return quote,False


def quote_rejection(price,day,quote_time,old_day,old_time,rec_day,today,*,now_time='',verified_completed_day=''):
    # R8-H1: only an independently verified latest completed close can
    # distinguish a same-day weekend recommendation from a stale quote.
    # Preserve all existing future/older-saved-price guards.
    if not valid_price(price):return 'NO_VALID_PRICE'
    if not day:return 'DATE_UNVERIFIED'
    if day>today or (day==today and now_time and quote_time and quote_time>now_time):return 'FUTURE_QUOTE'
    if old_day and day<old_day:return 'STALE_DATE'
    if rec_day and rec_day<today and day<=rec_day:return 'WAIT_NEW_TRADE'
    if rec_day and day<rec_day:
        if rec_day==today and day==verified_completed_day:
            try:
                if not is_session(date.fromisoformat(today)):
                    return 'WAIT_NEW_TRADE'
            except (ValueError, TypeError):
                pass
        return 'STALE_DATE'
    if old_day==day and old_time and (not quote_time or quote_time<old_time):return 'STALE_TIME'
    return ''
