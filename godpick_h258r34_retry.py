"""R34: explicit per-source retry eligibility; no price or authority mutation."""
from datetime import datetime, timedelta
import re

def wait_seconds(source, status, *, manual=False):
    status=str(status or '')
    if source=='daily': seconds=604800 if status=='NO_TARGET_QUOTES_CONFIRMED' else 86400
    elif source=='monthly': seconds=86400 if status.startswith(('HTTP_','SOURCE_')) else 604800
    elif source=='esb': seconds=86400
    elif source=='adjusted': seconds=21600
    else: raise ValueError('unknown source')
    # Only transient transport/5xx failures get earlier manual retry. Never
    # accelerate throttling, authorization, empty reports, or price conflicts.
    transient=status in ('SOURCE_UNAVAILABLE','PROVIDER_ERROR','ESB_SOURCE_TIMEOUT','ESB_SOURCE_READTIMEOUT','ESB_SOURCE_CONNECTTIMEOUT','ESB_SOURCE_CONNECTIONERROR','ESB_SOURCE_PENDING') or bool(re.fullmatch(r'(?:ESB_)?HTTP_(?:408|5\d\d)',status))
    # R36: manual negative observations are retryable after an hour, not a week.
    # This does not convert absence to positive evidence. Never accelerate 429,
    # authorization, archive conflicts, or adjusted-price disagreement.
    if manual and ((source=='daily' and status=='NO_TARGET_QUOTES_CONFIRMED') or
                   (source=='monthly' and status in ('NOT_LISTED_IN_REPORT','MONTHLY_POSITIVE_SCOPE_REVIEW','MONTHLY_EMPTY_UNPROVEN','MONTHLY_FIELDS_UNPROVEN','MONTHLY_IDENTITY_UNPROVEN','MONTHLY_UNIT_UNPROVEN'))):
        return min(seconds,3600)
    if manual and source=='esb' and status in ('ESB_FORM_ACTION_UNPROVEN','ESB_FORM_UNPROVEN','ESB_FORM_FIELDS_UNPROVEN','ESB_FIELDS_UNPROVEN'):
        return min(seconds,1800)
    return min(seconds,1800) if manual and transient else seconds

def next_due(source, status, stamp, now, *, manual=False):
    if status in ('COOLDOWN','BUDGET_DEFERRED','QUEUED','H190_PARTITION_MISSING',''):return None
    try:
        t=datetime.fromisoformat(stamp) if isinstance(stamp,str) else stamp
        if not isinstance(t,datetime) or t.tzinfo is None or t>now:return None
        return t+timedelta(seconds=wait_seconds(source,status,manual=manual))
    except (TypeError,ValueError,OverflowError):return None

def eligible(source,status,stamp,now,*,manual=False):
    end=next_due(source,status,stamp,now,manual=manual)
    return end is None or now>=end
