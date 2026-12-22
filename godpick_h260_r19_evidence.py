"""R19 source evidence classifications. Never creates a price, return or trade authority."""
from datetime import date, datetime, time
from zoneinfo import ZoneInfo
import re
TZ=ZoneInfo('Asia/Taipei')

def _stamp(v,day,now):
    try:
        t=datetime.fromisoformat(v)
        return t.tzinfo is not None and now.tzinfo is not None and t<=now and (t.astimezone(TZ).date()>date.fromisoformat(day) or (t.astimezone(TZ).date()==date.fromisoformat(day) and t.astimezone(TZ).time()>=time(18,15)))
    except (ValueError,TypeError,AttributeError):return False

def _zero(v,keys):
    return all(type(v.get(k)) in (int,float) and v[k]==0 for k in keys)

def source_state(v,now):
    if not isinstance(v,dict):return 'SOURCE_UNPROVEN'
    day=v.get('day');code=v.get('code');m=v.get('market')
    if m not in ('TWSE','TPEX') or not isinstance(code,str) or not re.fullmatch(r'[1-9]\d{3}',code):return 'SOURCE_UNPROVEN'
    a=v.get('monthly_activity');b=v.get('daily_activity')
    a=a if isinstance(a,dict) else {};b=b if isinstance(b,dict) else {}
    def proof(prefix):return bool(re.fullmatch(r'[a-f0-9]{64}',str(v.get(prefix+'_report_sha256') or '')) and _stamp(v.get(prefix+'_observed_at'),day,now))
    mz=proof('monthly') and v.get('monthly_status')=='OFFICIAL_ZERO_VOLUME' and a.get('月報證據分類')=='ZERO_DISPLAY_ALL_ACTIVITY_FIELDS' and _zero(a,('月報顯示量','月報顯示金額','月報顯示筆數'))
    dz=proof('daily') and v.get('daily_status')=='NO_TARGET_QUOTES_CONFIRMED' and b.get('code')==code and b.get('status')=='DAILY_REPORT_ZERO_ACTIVITY' and _zero(b,('reported_shares','reported_amount','reported_trades'))
    if mz and dz:return 'DUAL_REPORT_ZERO_ACTIVITY_NO_PRICE'
    if mz or (v.get('monthly_status')=='OFFICIAL_ZERO_VOLUME' and _stamp(v.get('monthly_observed_at'),day,now)):return 'MONTHLY_ZERO_DAILY_UNPROVEN'
    return 'SOURCE_UNPROVEN'

def missing_close_day(archive,today,quote_day,old_day,market):
    if market not in ('上市','上櫃'):return ''
    # All official_backup rows must have a single verified completed day and
    # both market partitions. Do not infer absence from a provider or empty map.
    if not archive:return ''
    days={q[3] for q in archive.values()}; markets={q[1] for q in archive.values()}
    if len(days)!=1 or markets!={'上市','上櫃'}:return ''
    d=next(iter(days))
    return d if d==today and (not quote_day or quote_day<d) and (not old_day or old_day<d) else ''
