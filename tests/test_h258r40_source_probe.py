import copy
from datetime import datetime
from zoneinfo import ZoneInfo
import pytest
import godpick_h258r28_actions as act
import godpick_h258r31_page10 as page
import godpick_h190_market_archive as ar
import test_h258r28_actions as a
import test_h258r27_evidence as e

NOW=datetime(2026,12,4,23,30,tzinfo=ZoneInfo('Asia/Taipei'))

def test_action_securities_keep_distinct_identity():
    raw=a.raw();raw['data'] += [['115年11月03日','2330A','100','95','息'],['115年11月03日','910001','20','19','息']]
    events=act.parse_report(raw,'TWSE','2026-11-01','2026-11-27',NOW)
    assert {x['code'] for x in events}=={'2330','2330A','910001'}
    assert not ar.CODE.fullmatch('2330A')
    assert not act.action_code_valid('2330A!')
    raw['data'] += [raw['data'][1]]
    with pytest.raises(ValueError,match='ACTION_ROW_DUPLICATE_KEY'):act.parse_report(raw,'TWSE','2026-11-01','2026-11-27',NOW)

class Response:
    def __init__(self,raw,status=200):self.raw=raw;self.status_code=status
    def json(self):return self.raw
class HTTP:
    def __init__(self):self.calls=[]
    def get(self,url,**kwargs):
        self.calls.append((url,kwargs))
        if 'exRight' in url or 'exDailyQ' in url:
            raw=a.raw(start='2026-04-01',end='2026-04-30');raw['data'][0][0]='115年04月03日';raw['unrelated']='not included';return Response(raw)
        raw=e.esb_raw(kwargs['params']['code']);raw['fields'][1]='成交均價';raw['data'][0][0]=kwargs['params']['date'];return Response(raw)

def test_probe_captures_rejected_fields_without_writes(monkeypatch,tmp_path):
    import godpick_h258r27_evidence as esb
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(esb,'discover_esb_endpoint',lambda http:'https://www.tpex.org.tw/www/zh-tw/emerging/test')
    h=HTTP();r=page.source_probe(http=h,now=NOW)
    assert len(h.calls)==4 and len(r['samples'])==4 and r['diagnostic_only']
    assert r['samples']['TWSE_2026_04']['parser_status']=='VERIFIED_SAMPLE_ONLY'
    assert 'unrelated' not in r['samples']['TWSE_2026_04']['public_json']
    assert r['samples']['ESB_3585_2026-07']['parser_status']=='ESB_FIELDS_UNPROVEN'
    assert '成交均價' in r['samples']['ESB_3585_2026-07']['public_json']['fields']
    assert all(k['allow_redirects'] is False and 'Authorization' not in k['headers'] for _,k in h.calls)
    assert not list(tmp_path.iterdir())

def test_probe_reports_discovery_failure_without_inventing_route(monkeypatch):
    import godpick_h258r27_evidence as esb
    def fail(http):raise ValueError('ESB_FORM_ACTION_UNPROVEN')
    monkeypatch.setattr(esb,'discover_esb_endpoint',fail)
    h=HTTP();r=page.source_probe(http=h,now=NOW)
    assert len(h.calls)==2 and r['esb_discovery_error']=='ESB_FORM_ACTION_UNPROVEN'
