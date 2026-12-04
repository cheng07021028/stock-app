from datetime import timedelta
import pytest
import godpick_h213_quality_gate as monthly
import godpick_h258r27_evidence as esb
import godpick_h258r28_actions as act
from tools import h250r10_gap_repair as gap
import test_h213_quality_gate as fixture
import test_h250r7_tracking as tracking
import test_h258r28_actions as actions


def test_tpex_lot_label_explicit_thousand_shares():
    raw=fixture.monthly_raw(market='TPEX')
    raw['tables'][0]['fields'][1]='成交張數'
    rows,states=monthly.monthly(raw,'TPEX','1700','2026-11',fixture.OBS)
    assert rows[fixture.DAY][5:]==[100000,10000000,20]
    assert states[fixture.DAY]=='POSITIVE_QUOTE'


def test_duplicate_price_column_is_not_silently_selected():
    raw=fixture.monthly_raw()
    raw['tables'][0]['fields'].append('收盤')
    for row in raw['tables'][0]['data']:row.append('999')
    with pytest.raises(ValueError,match='monthly fields'):
        monthly.monthly(raw,'TWSE','1700','2026-11',fixture.OBS)


class Html:
    def __init__(self,body):self.body=body
    def get(self,*a,**k):
        assert k['allow_redirects'] is False
        return type('Response',(),{'status_code':200,'text':self.body})()


def page(script,action='#'):
    return f'<form id="tables-form" action="{action}"><input name="code"><input name="date"></form><script>{script}</script>'


def test_literal_script_action_without_form_action():
    html=page('tables.init({ pattern: API_PATTERN, action: "esb/trading/example", options: {} });')
    assert esb.discover_esb_endpoint(Html(html))=='https://www.tpex.org.tw/www/zh-tw/esb/trading/example'

@pytest.mark.parametrize('script,action',[
    ('tables.init({pattern: API_PATTERN, action: "https://evil.example/route"});','#'),
    ('tables.init({pattern: API_PATTERN, action: dynamicRoute});','#'),
    ('tables.init({pattern: API_PATTERN, action: "esb/other"});','esb/foo'),
    ('tables.init({pattern: API_PATTERN, action: "esb/foo", action: "esb/bar"});','#'),
    ('const action="esb/foo";','#'),
])
def test_script_discovery_fails_closed(script,action):
    with pytest.raises(ValueError):esb.discover_esb_endpoint(Html(page(script,action)))


def test_tpex_new_action_receipt_and_legacy_compatible(tmp_path):
    now=actions.archive().cal.now
    for url in (act.URLS['TPEX'],act.TPEX_ACTION_API):
        v=act.receipt(actions.raw(),'TPEX','2026-11-01','2026-11-27',now,source_url=url)
        p=tmp_path/'TPEX'/'2026-11'/(v['sha256']+'.json.gz');act.ar._write(p,v)
        assert act.verify_receipt(p,now)['source_url']==url
    with pytest.raises(ValueError,match='ACTION_SOURCE_INVALID'):
        act.receipt(actions.raw(),'TPEX','2026-11-01','2026-11-27',now,source_url='https://evil.example/')


def test_manual_daily_queue_prioritizes_unattempted_remote_history(tmp_path,monkeypatch):
    a=tracking.archive();m,c='TWSE','2330';d1,d2=tracking.DAYS[4:6]
    a.bars[m,c].pop(d1,None);a.bars[m,c].pop(d2,None)
    prior={(m,d1,c):{'daily_status':'NO_TARGET_QUOTES_CONFIRMED','daily_observed_at':(a.cal.now-timedelta(hours=2)).isoformat()}}
    calls=[]
    def get(http,url,params,timeout):
        calls.append(params['date']);raise RuntimeError('HTTP 503')
    monkeypatch.setattr(gap.ar,'_get',get)
    res=gap.recover([dict(market=m,day=d,code=c) for d in (d1,d2)],tmp_path,apply=True,durable=True,archive=a,now=a.cal.now,prior_reviews=prior,manual=True,budget=1,pause=0)
    assert calls==[d2.replace('-','')]
    assert res['requests']==1


def test_monthly_failure_signature_contains_schema_not_rows(monkeypatch):
    a=tracking.archive(missing=tracking.DAYS[5]);d=tracking.DAYS[5]
    raw={'tables':[{'fields':['日期','成交張數','unknown token'],'data':[['secret row']]}]}
    monkeypatch.setattr(gap.ar,'_get',lambda *args:raw)
    r=gap.monthly_review([dict(market='TWSE',day=d,code='2330')],a,now=a.cal.now,manual=True)
    assert r['reviews'][0]['monthly_status']=='MONTHLY_FIELDS_UNPROVEN'
    assert r['reviews'][0]['monthly_field_signature']==[['日期','成交張數','[UNRECOGNIZED_LABEL]']]
    assert 'secret row' not in str(r)
