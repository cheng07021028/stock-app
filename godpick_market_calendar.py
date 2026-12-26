"""H260-R23: published TWSE annual closures, independent from observed bars.
Sources: TWSE 115/116 annual calendar (holidaySchedule), 115/12/11
臺證交字第1150207467號, 115/12/18 臺證交字第1150207652號.
No missing quote or HTTP error can create a closure. Unlisted weekdays remain
expected sessions, not proof of a trade; actual market evidence is still required.
"""
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo
from pathlib import Path
import json
from functools import lru_cache
TW = ZoneInfo('Asia/Taipei')
VERSION = 'H260-R23'
# Regular equity market days, including settlement-only closures.
CLOSED_2026 = frozenset('2026-01-01 2026-02-12 2026-02-13 2026-02-16 2026-02-17 2026-02-18 2026-02-19 2026-02-20 2026-02-27 2026-04-03 2026-04-06 2026-05-01 2026-06-19 2026-09-25 2026-09-28 2026-10-09 2026-10-26 2026-12-25'.split())
CLOSED_2027 = frozenset('2027-01-01 2027-02-02 2027-02-03 2027-02-04 2027-02-05 2027-02-08 2027-02-09 2027-02-10 2027-03-01 2027-04-05 2027-04-06 2027-04-30 2027-06-09 2027-09-15 2027-09-28 2027-10-11 2027-10-25 2027-12-24 2027-12-31'.split())

def as_day(value):
    if isinstance(value, datetime):
        return value.astimezone(TW).date() if value.tzinfo else value.date()
    if isinstance(value, date): return value
    return date.fromisoformat(str(value)[:10])

@lru_cache(maxsize=8)
def _extra(path, mtime, size):
    raw=json.loads(Path(path).read_text(encoding='utf-8-sig'))
    vals=raw.get('closed_dates',[]) if isinstance(raw,dict) else raw
    if not isinstance(vals,list): raise ValueError('closure list invalid')
    return frozenset(date.fromisoformat(v).isoformat() for v in vals)

def closed_dates():
    # Preserve the existing operator-maintained extension used by utils.py.
    p=Path(__file__).resolve().parent/'godpick_twse_holidays.json'
    try:
        st=p.stat(); extra=_extra(str(p),st.st_mtime_ns,st.st_size)
    except (OSError,ValueError,TypeError): extra=frozenset()
    return CLOSED_2026 | CLOSED_2027 | extra

def is_announced_closed(value): return as_day(value).isoformat() in closed_dates()

def is_session(value):
    d=as_day(value);return d.weekday()<5 and not is_announced_closed(d)

def previous_session(value):
    d=as_day(value)
    while not is_session(d):d-=timedelta(days=1)
    return d

def expected_session(now, release=time(18,15)):
    t=now.astimezone(TW) if now.tzinfo else now.replace(tzinfo=TW)
    d=t.date() if t.time()>=release else t.date()-timedelta(days=1)
    return previous_session(d)

def has_announced_closure(start,end):
    a,b=as_day(start),as_day(end)
    return any(a.isoformat()<v<=b.isoformat() for v in closed_dates())
