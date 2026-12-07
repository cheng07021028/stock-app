# -*- coding: utf-8 -*-
"""R27: strict separate lifecycle and normalized provider evidence.
No synthetic quotes, no authority or trading changes. ESB last trades are NOT
mainboard closes. All persisted evidence stays in protected R10 diagnostics.
"""
from datetime import datetime, timedelta, time as clock
from pathlib import Path
import re, time, hashlib
from html.parser import HTMLParser
from urllib.parse import urlsplit
from collections import defaultdict
import godpick_h190_market_archive as ar

VERSION='H258R27_V1'
ESB_URL='https://www.tpex.org.tw/zh-tw/esb/trading/info/stock-pricing.html'
CONVERSION_DAY='2026-09-03'
STOP_DAY='2026-08-24'
NORMALIZED='H258R27_PROVIDER_CONSTANT_SCALE_V1'


def conversion_review(row,a,ident):
    """Official 1:1 successor valuation, never a fill or dividend-adjusted return."""
    from godpick_h258r19_market_scope import CONVERSION_SOURCE, STOP_SOURCE
    from godpick_h250r7_tracking import positive
    rid,m,c,d=ident
    if m!='TPEX' or c!='5371' or not d<STOP_DAY or a.latest<CONVERSION_DAY:return None
    proof={'version':VERSION,'identity':list(ident),'effective':CONVERSION_DAY,
           'stop_from':STOP_DAY,'successor':'3718','shares_per_original_share':1,
           'source':CONVERSION_SOURCE,'stop_source':STOP_SOURCE,'day':a.latest,
           'status':'SUCCESSOR_QUOTE_PENDING'}
    # Both full market partitions must exist and neither identifier may be ambiguous.
    if not all(x in a.markets.get(k,{}) for x in (d,a.latest) for k in ('TWSE','TPEX')):return proof
    if any(x in a.quotes.get(k,{}) for k,x in [(('TWSE','5371'),d),(('TWSE','3718'),a.latest),(('TPEX','5371'),a.latest)]):
        return dict(proof,status='LIFECYCLE_CONFLICT')
    anchor=positive(a.quotes.get(('TPEX','5371'),{}).get(d));end=positive(a.quotes.get(('TPEX','3718'),{}).get(a.latest));base=positive(a.base(row,ident))
    if not all((anchor,end,base)):return proof
    return dict(proof,status='SUCCESSOR_VALUATION_VERIFIED',anchor_close=anchor,base=base,successor_close=end,
                price_return_pct=round((end/base-1)*100,2),basis='ONE_FOR_ONE_SUCCESSOR_PRICE_ONLY_NOT_TOTAL_RETURN_OR_FILL')


def _scaled(row,a,ident,bars,sha,symbol,day):
    from godpick_h250r7_tracking import positive, _close_match
    from godpick_h250r2_nday import months
    from godpick_h258r19_market_scope import cross_transfer,routed_archive,TRANSFER
    _,m,c,d=ident
    cross=cross_transfer(ident,day)
    if day not in a.cal.dayset or d not in a.cal.dayset or day>a.latest:return None
    if any(x not in a.cal.cal for x in months(d,day)):return None
    if symbol!=c+('.TW' if m=='TWSE' or cross else '.TWO') or not isinstance(sha,str) or not re.fullmatch(r'[0-9a-f]{64}',sha):return None
    sessions=[x for x in a.cal.days if d<=x<=day]
    if len(sessions)<5:return None
    a=routed_archive(a,ident) if cross else a
    q=a.quotes.get((m,c),{});base=positive(a.base(row,ident));raw=[]
    if not base:return None
    for x in sessions:
        v=bars.get(x);p=positive(q.get(x))
        if not p or not isinstance(v,(tuple,list)) or len(v)!=2 or not all(positive(k) for k in v):return None
        raw.append([x,float(v[0]),float(v[1])])
    # A single proportional rescaling must explain EVERY overlapping session.
    # No inferred split date, no varying ratio, no tolerance change on raw checks.
    factor=raw[0][1]/q[d]
    if not 0.001<=factor<=1000 or (not cross and _close_match(raw[0][1],q[d])):return None
    if not all(_close_match(v/factor,q[x]) for x,v,_ in raw):return None
    try:value=round((raw[-1][2]/raw[0][2]*q[d]/base-1)*100,2)
    except (OverflowError,ZeroDivisionError):return None
    if ar._num(value) is None:return None
    return {'version':NORMALIZED,'identity':list(ident),'day':day,'symbol':symbol,'source_sha256':sha,'base':base,
            'factor':factor,'sessions':raw,'value':value,**({'market_route':TRANSFER} if cross else {}),'basis':'FULL_SESSION_CONSTANT_SCALE_PROVIDER_CANDIDATE_NOT_OFFICIAL_TOTAL_RETURN'}


def scaled_delta(row,a,ident,provider):
    from godpick_h250r7_tracking import ADJ_VALUE,ADJ_PROOF,compact
    if not isinstance(provider,dict):return {},'OFFICIAL_RAW_MISMATCH'
    bars=provider.get('bars')
    if not isinstance(bars,dict):return {},'OFFICIAL_RAW_MISMATCH'
    p=_scaled(row,a,ident,bars,provider.get('sha256'),provider.get('symbol'),a.latest)
    return ({ADJ_VALUE:p['value'],ADJ_PROOF:compact(p)},'ADJUSTED_CORROBORATED') if p else ({},'OFFICIAL_RAW_MISMATCH')


def scaled_valid(row,a,ident,p,day):
    from godpick_h250r7_tracking import ADJ_VALUE,number
    try:
        seq=p['sessions'];bars={x:(r,v) for x,r,v in seq}
        if len(bars)!=len(seq):return False
        verified=_scaled(row,a,ident,bars,p['source_sha256'],p['symbol'],day)
        return verified is not None and p==verified and number(row.get(ADJ_VALUE))==p['value']
    except (KeyError,TypeError,ValueError,OverflowError):return False


def parse_esb(raw,code,month,now):
    """Validate response identity and dates; no average->last or OHLC fallback."""
    if not isinstance(raw,dict) or not re.fullmatch(r'[1-9]\d{3}',code) or not re.fullmatch(r'\d{4}-\d{2}',month):raise ValueError('ESB_BAD_REQUEST')
    if now.tzinfo is None or str(raw.get('stat','')).lower() not in ('','ok'):raise ValueError('ESB_SOURCE_REJECTED')
    candidates=[]
    aliases={'day':('日期','成交日期'),'last':('最後成交價','最後成交價(元)'), 'high':('最高成交價','最高成交價(元)'), 'low':('最低成交價','最低成交價(元)'), 'volume':('成交股數','成交股數(股)','成交量(股)')}
    for t in raw.get('tables') or [raw]:
        if not isinstance(t,dict):continue
        f=[ar._field(x) for x in t.get('fields',t.get('headers',[]))]
        indexes={k:[i for i,x in enumerate(f) if x in v] for k,v in aliases.items()}
        if all(len(v)==1 for v in indexes.values()):candidates.append((t,{k:v[0] for k,v in indexes.items()}))
    if len(candidates)!=1:raise ValueError('ESB_FIELDS_UNPROVEN')
    t,i=candidates[0];ids=set()
    for obj in (raw,t):
        for k in ('code','stockNo','stockCode','股票代號','證券代號'):
            if obj.get(k) is not None:ids.add(str(obj[k]).strip())
        for k in ('title','subtitle','name'):
            # Remove complete calendar dates, not arbitrary four-digit numbers.
            label=re.sub(r'(?<!\d)\d{2,4}(?:年|[-/])\d{1,2}(?:月|[-/])\d{1,2}日?(?!\d)', ' ', str(obj.get(k,'')))
            ids.update(re.findall(r'(?<!\d)([1-9]\d{3})(?!\d|年)',label))
    if ids!={code}:raise ValueError('ESB_IDENTITY_UNPROVEN')
    rows={};seen=set();now=now.astimezone(ar.TZ)
    for x in t.get('data',[]):
        if not isinstance(x,(list,tuple)) or len(x)<=max(i.values()):raise ValueError('ESB_SHORT_ROW')
        d=ar._day(x[i['day']]);h,l,p,v=(ar._num(x[i[k]]) for k in ('high','low','last','volume'))
        if d[:7]!=month or d in seen or d>now.date().isoformat() or (d==now.date().isoformat() and now.time()<clock(18,15)):raise ValueError('ESB_DATE_UNPROVEN')
        seen.add(d)
        if all(k is not None and k>0 for k in (h,l,p,v)) and l<=p<=h and v.is_integer():rows[d]=[p,h,l,int(v)]
    if not rows:raise ValueError('ESB_NO_POSITIVE_LAST_TRADE')
    return rows



ESB_AVERAGE_API='https://www.tpex.org.tw/www/zh-tw/emerging/historical'
ESB_AVERAGE_FIELDS=('成交股數','成交金額(元)','成交最高','成交最低','成交均價','筆數')

def parse_esb_average(raw,code,month,now,*,endpoint):
    """Observed 13-column schema. Keep both groups distinct; no last/close."""
    if endpoint!=ESB_AVERAGE_API or not isinstance(raw,dict) or now.tzinfo is None or not re.fullmatch(r'[1-9]\d{3}',code) or not re.fullmatch(r'\d{4}-\d{2}',month):raise ValueError('ESB_AVERAGE_SOURCE_UNPROVEN')
    if str(raw.get('stat','')).lower()!='ok' or raw.get('date')!=month.replace('-','')+'01':raise ValueError('ESB_AVERAGE_RANGE_UNPROVEN')
    tables=raw.get('tables')
    if not isinstance(tables,list) or len(tables)!=1 or not isinstance(tables[0],dict):raise ValueError('ESB_FIELDS_UNPROVEN')
    t=tables[0]; fields=tuple(ar._field(x) for x in t.get('fields',[]))
    if fields!=('日期',)+ESB_AVERAGE_FIELDS*2 or t.get('title')!='興櫃個股歷史行情':raise ValueError('ESB_FIELDS_UNPROVEN')
    y,m=map(int,month.split('-')); label=f'{y-1911}年{m:02d}月'
    if t.get('date')!=label or not re.fullmatch(re.escape(label)+r'\s+'+re.escape(code)+r'\s+\S.*',str(t.get('subtitle',''))):raise ValueError('ESB_IDENTITY_UNPROVEN')
    for obj in (raw,t):
        for key in ('code','stockNo','stockCode','股票代號','證券代號'):
            if key in obj and str(obj[key]).strip()!=code:raise ValueError('ESB_IDENTITY_UNPROVEN')
    data=t.get('data');now=now.astimezone(ar.TZ);rows={};seen=set()
    if not isinstance(data,list) or type(t.get('totalCount')) is not int or t['totalCount']!=len(data):raise ValueError('ESB_AVERAGE_COUNT_UNPROVEN')
    for row in data:
        if not isinstance(row,(list,tuple)) or len(row)!=13:raise ValueError('ESB_SHORT_ROW')
        d=ar._day(row[0])
        if d[:7]!=month or d in seen or d>now.date().isoformat() or (d==now.date().isoformat() and now.time()<clock(18,15)):raise ValueError('ESB_DATE_UNPROVEN')
        seen.add(d);groups=[]
        for offset in (1,7):
            vals=[ar._num(x) for x in row[offset:offset+6]]
            if any(v is None or v<0 for v in vals):raise ValueError('ESB_AVERAGE_VALUE_UNPROVEN')
            n,amount,h,l,avg,trades=vals
            if not all(x.is_integer() for x in (n,amount,trades)):raise ValueError('ESB_AVERAGE_UNIT_UNPROVEN')
            if n==0 and all(v==0 for v in vals):groups.append([0,0,0,0,0,0]);continue
            if not (n>0 and amount>0 and trades>0 and 0<l<=avg<=h and abs(amount/n-avg)<=.011):raise ValueError('ESB_AVERAGE_VALUE_UNPROVEN')
            groups.append([int(n),int(amount),h,l,avg,int(trades)])
        if any(g[0]>0 for g in groups):rows[d]=groups
    if not rows:raise ValueError('ESB_NO_POSITIVE_AVERAGE')
    return rows


def _api_url(action):
    """Only the official site's published same-origin data form action."""
    action=str(action or '').strip()
    if not action:raise ValueError('ESB_FORM_ACTION_UNPROVEN')
    if action.startswith('https://www.tpex.org.tw/'):
        url=action
    elif action.startswith('/www/zh-tw/'):
        url='https://www.tpex.org.tw'+action
    elif action.startswith('www/zh-tw/'):
        url='https://www.tpex.org.tw/'+action
    elif re.fullmatch(r'[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)+',action):
        url='https://www.tpex.org.tw/www/zh-tw/'+action
    else:raise ValueError('ESB_FORM_ACTION_UNPROVEN')
    u=urlsplit(url)
    if u.scheme!='https' or u.netloc!='www.tpex.org.tw' or u.query or u.fragment or not re.fullmatch(r'/www/zh-tw/[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)+',u.path):raise ValueError('ESB_FORM_ACTION_UNPROVEN')
    return url

class _Form(HTMLParser):
    def __init__(self):super().__init__();self.forms=[];self.current=None;self.scripts=[];self.script=None
    def handle_starttag(self,tag,attrs):
        attrs=dict(attrs)
        if tag=='script' and not attrs.get('src'):
            self.script=[]
        if tag=='form':
            if attrs.get('id')=='tables-form':
                self.current=[attrs.get('action'),set(),{k:attrs[k] for k in ('data-action','data-url','data-api','data-endpoint') if attrs.get(k)}];self.forms.append(self.current)
            else:self.current=None
        elif self.current is not None and tag in ('input','select') and attrs.get('name'):
            self.current[1].add(attrs['name'])
    def handle_data(self,data):
        if self.script is not None:self.script.append(data)
    def handle_endtag(self,tag):
        if tag=='form':self.current=None
        if tag=='script' and self.script is not None:
            self.scripts.append(''.join(self.script));self.script=None

def discover_esb_endpoint(http):
    # Do not send credentials or follow redirects. Never guess an API route.
    response=http.get(ESB_URL,headers={'User-Agent':'StockApp-H258R34/1.0','Accept':'text/html'},timeout=8,allow_redirects=False)
    if response.status_code!=200:raise ValueError('ESB_HTTP_'+str(response.status_code))
    body=response.text
    if not isinstance(body,str) or len(body)>2_000_000:raise ValueError('ESB_FORM_BODY_UNPROVEN')
    parser=_Form();parser.feed(body)
    if len(parser.forms)!=1:raise ValueError('ESB_FORM_UNPROVEN')
    action,fields,alternates=parser.forms[0]
    if not {'code','date'}<=fields:raise ValueError('ESB_FORM_FIELDS_UNPROVEN')
    # HTML forms may use a placeholder action and a published data attribute.
    # Reject ambiguous or cross-origin candidates; never invent an endpoint.
    candidates=set()
    for value in [action,*alternates.values()]:
        if not value or value.strip() in ('#','javascript:void(0)','javascript:void(0);'):continue
        candidates.add(_api_url(value))
    # TPEx pages also declare their data route in a literal tables.init config.
    # Parse only the bounded prefix, never execute JavaScript or follow a script URL.
    for script in parser.scripts:
        for match in re.finditer(r"\btables\s*\.\s*init\s*\(\s*\{([^{}]{0,1500})",script):
            config=match.group(1)
            if not re.search(r"(?:^|,)\s*pattern\s*:\s*API_PATTERN\s*(?:,|$)",config):continue
            actions=re.findall(r"(?:^|,)\s*action\s*:\s*(['\"])([^'\"\r\n]+)\1\s*(?=,|$)",config)
            if len(actions)!=1:raise ValueError('ESB_FORM_ACTION_UNPROVEN')
            candidates.add(_api_url(actions[0][1]))
    if len(candidates)!=1:raise ValueError('ESB_FORM_ACTION_UNPROVEN')
    return candidates.pop()

def fetch_esb_json(http,endpoint,code,month):
    endpoint=_api_url(endpoint)
    response=http.get(endpoint,params={'code':code,'date':month.replace('-','/')+'/01','response':'json'},headers={'User-Agent':'StockApp-H258R34/1.0','Accept':'application/json'},timeout=8,allow_redirects=False)
    if response.status_code!=200:raise ValueError('ESB_HTTP_'+str(response.status_code))
    try:raw=response.json()
    except (TypeError,ValueError):raise ValueError('ESB_NON_JSON_RESPONSE') from None
    if not isinstance(raw,dict):raise ValueError('ESB_JSON_SHAPE_UNPROVEN')
    return raw

def receipt(raw,code,month,now,*,endpoint=None):
    doc={'version':VERSION,'market':'ESB','code':code,'month':month,'observed_at':now.isoformat(),'source_url':ESB_URL,'raw':raw,**({'data_source_url':_api_url(endpoint)} if endpoint else {})}
    try:doc['rows']=parse_esb(raw,code,month,now)
    except ValueError as exc:
        if str(exc)!='ESB_FIELDS_UNPROVEN' or endpoint!=ESB_AVERAGE_API:raise
        doc['rows']={};doc['average_rows']=parse_esb_average(raw,code,month,now,endpoint=endpoint)
    return ar._seal(doc)


def verify_receipt(path,now):
    v=ar._read(path);obs=datetime.fromisoformat(v['observed_at'])
    if obs.tzinfo is None or obs>now or v.get('version')!=VERSION or v.get('market')!='ESB' or v.get('source_url')!=ESB_URL:raise ValueError('ESB_RECEIPT_INVALID')
    if 'average_rows' in v:
        if v.get('rows')!={} or v['average_rows']!=parse_esb_average(v['raw'],v['code'],v['month'],obs,endpoint=v.get('data_source_url')):raise ValueError('ESB_RECEIPT_INVALID')
    elif v.get('rows')!=parse_esb(v['raw'],v['code'],v['month'],obs):raise ValueError('ESB_RECEIPT_INVALID')
    if 'data_source_url' in v and _api_url(v['data_source_url'])!=v['data_source_url']:raise ValueError('ESB_RECEIPT_SOURCE_INVALID')
    if path.name!=ar._seal(v)['sha256']+'.json.gz' or path.parent.name!=v['month'] or path.parent.parent.name!=v['code']:raise ValueError('ESB_PATH_MISMATCH')
    return v


def collect_esb(items,a,root,*,prior=None,http=None,budget=8,manual=False,endpoint_override=None):
    """Only known scope reviews; bounded, separate public archive, never mutate H190 bars."""
    from godpick_h258r19_market_scope import scope_review
    from godpick_h258r34_retry import next_due
    queue=defaultdict(set);prior=prior or {};now=a.cal.now;out={};requests=0;found=0;deadline=time.monotonic()+60
    average_found=0;cooled=0;cached=0;deferred=0;retry_times=[];source_reasons=defaultdict(int);group_results={};endpoint=_api_url(endpoint_override) if manual and endpoint_override else None;discovery_error=None;discovery_requests=0;limited=False
    for x in items:
        m,c,d=x['market'],x['code'],x['day'];s=scope_review(m,c,d,a)
        if s and s.get('scope_status')=='EMERGING_SCOPE_REVIEW':queue[c,d[:7]].add(d)
    for (c,month),days in sorted(queue.items(),key=lambda x:(min(prior.get(('TPEX',d,x[0][0]),{}).get('esb_observed_at','') for d in x[1]),x[0])):
        base=Path(root)/'data/h190/esb_r27'/c/month;values=defaultdict(set);digests=defaultdict(set);averages=defaultdict(set);average_digests=defaultdict(set)
        for path in sorted(base.glob('*.json.gz')):
            v=verify_receipt(path,now)
            for d,x in v['rows'].items():values[d].add(tuple(x));digests[d].add(path.name.split('.')[0])
            for d,x in v.get('average_rows',{}).items():averages[d].add(tuple(map(tuple,x)));average_digests[d].add(path.name.split('.')[0])
        missing=[d for d in days if not values[d] and not averages[d]]
        def due(d):
            old=prior.get(('TPEX',d,c),{})
            end=next_due('esb',old.get('esb_status'),old.get('esb_observed_at'),now,manual=manual)
            if end is not None and now<end:retry_times.append(end);return False
            return True
        failure=None;attempted=False
        eligible_days=[d for d in missing if due(d)]
        if not missing:cached+=1
        elif not eligible_days:cooled+=1
        elif requests>=budget or time.monotonic()>=deadline or limited:deferred+=1
        if eligible_days and requests<budget and time.monotonic()<deadline and not limited:
            attempted=True
            try:
                if http is None:
                    import requests as req
                    http=req.Session()
                if manual:
                    if endpoint is None:
                        discovery_requests+=1
                        try:endpoint=discover_esb_endpoint(http)
                        except Exception:
                            limited=True
                            raise
                    requests+=1;raw=fetch_esb_json(http,endpoint,c,month)
                else:
                    # H259: central workers previously queried the HTML landing page.
                    # The actual R40/R41 source probe proved this exact JSON endpoint.
                    endpoint=ESB_AVERAGE_API
                    requests+=1;raw=fetch_esb_json(http,endpoint,c,month)
                v=receipt(raw,c,month,now,endpoint=endpoint); path=base/(v['sha256']+'.json.gz')
                if not path.exists():ar._write(path,v)
                verify_receipt(path,now)
                for d,x in v['rows'].items():values[d].add(tuple(x));digests[d].add(v['sha256'])
                for d,x in v.get('average_rows',{}).items():averages[d].add(tuple(map(tuple,x)));average_digests[d].add(v['sha256'])
            except Exception as exc:
                reason=str(exc).replace('HTTP ','HTTP_')
                failure=reason if re.fullmatch(r'ESB_[A-Z0-9_]+',reason) else 'ESB_'+reason if re.fullmatch(r'HTTP_[0-9]{3}',reason) else 'ESB_SOURCE_'+type(exc).__name__.upper()
                if not re.fullmatch(r'ESB_[A-Z0-9_]{1,70}',failure):failure='ESB_SOURCE_PENDING'
                if manual and endpoint is None:discovery_error=failure
                if failure=='ESB_HTTP_429':limited=True
        if attempted:
            outcome=failure or ('ESB_TARGET_VERIFIED' if any(len(values[d])==1 for d in eligible_days) else 'ESB_AVERAGE_TARGET_VERIFIED' if any(len(averages[d])==1 for d in eligible_days) else 'ESB_NO_TARGET_LAST_TRADE')
            source_reasons[outcome]+=1
            group_results[c+'_'+month.replace('-','_')]=outcome
        for d in sorted(days):
            k=('TPEX',d,c);v={'market':'TPEX','code':c,'day':d}
            if len(values[d])==1:
                p,h,l,n=next(iter(values[d]));v.update(esb_status='ESB_LAST_TRADE_VERIFIED_SEPARATE_SCOPE',esb_last=p,esb_high=h,esb_low=l,esb_volume=n,esb_receipts=sorted(digests[d]));found+=1
            elif len(values[d])>1 or len(averages[d])>1:v['esb_status']='ESB_RECEIPT_CONFLICT'
            elif len(averages[d])==1:
                v.update(esb_status='ESB_AVERAGE_VERIFIED_SEPARATE_SCOPE',esb_average_groups=[list(x) for x in next(iter(averages[d]))],esb_average_receipts=sorted(average_digests[d]));average_found+=1
            elif failure and d in eligible_days:v.update(esb_status=failure,esb_observed_at=now.isoformat())
            elif attempted and not failure:v.update(esb_status='ESB_NO_TARGET_LAST_TRADE',esb_observed_at=now.isoformat())
            else:continue
            out[k]=v
    return out,{'esb_requests':requests,'esb_source_reasons':dict(source_reasons),'esb_group_results':group_results,'esb_verified_targets':found,'esb_average_verified_targets':average_found,'esb_target_groups':len(queue),'esb_discovery_requests':discovery_requests,'esb_endpoint_override_used':bool(manual and endpoint_override),'esb_discovery_error':discovery_error or '','esb_cooldown_groups':cooled,'esb_cached_groups':cached,'esb_deferred_groups':deferred,'esb_next_retry_epoch':int(min(retry_times).timestamp()) if retry_times else 0}
