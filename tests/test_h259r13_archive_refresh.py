from datetime import datetime
from unittest.mock import Mock
import sys
import pytest
import godpick_h190_market_archive as ar
import godpick_h258_calendar as c
from test_h258_calendar import HTTP,payload
from test_h190_market_archive import raw
from test_h259r101_arrow_display import FakeStreamlit
NOW=datetime.fromisoformat('2026-12-14T19:39:06+08:00')
OLD=datetime.fromisoformat('2026-12-13T22:49:30+08:00')
DAYS=['2026-12-07','2026-12-08','2026-12-09','2026-12-10','2026-12-11','2026-12-14']
@pytest.fixture(autouse=True)
def reset():
    c._ATTEMPTS.clear()
    yield
    c._ATTEMPTS.clear()

def seed(root):
    c.record(root,payload(DAYS[:-1],OLD))

def test_r12_stale_recovery(tmp_path):
    root=tmp_path/'data/h190';seed(root)
    before=c.latest_quote_status(root,NOW)
    assert before['reason']=='H190_CALENDAR_STALE' and not before['paired_ready']
    out=c.refresh(tmp_path,http=HTTP(DAYS),now=NOW,parallel_markets=True)
    assert out['paired_ready'] and out['latest']==DAYS[-1] and out['requests']==3
    assert all(v['status']=='VERIFIED' for v in out['markets'].values())
    assert c.refresh(tmp_path,http=HTTP(DAYS),now=NOW)['refresh']=='COOLDOWN'

@pytest.mark.parametrize('market', ['TWSE','TPEX'])
def test_bad_existing_partition_never_overwritten(tmp_path,market):
    root=tmp_path/'data/h190';seed(root);path=root/'daily'/market/(DAYS[-1]+'.json.gz');path.parent.mkdir(parents=True);path.write_bytes(b'corrupt')
    out=c.refresh(tmp_path,http=HTTP(DAYS),now=NOW)
    assert out['ready'] and not out['paired_ready'] and out['refresh']=='SOURCE_PENDING'
    assert out['markets'][market]['status']=='QUOTE_INVALID_OR_PENDING' and path.read_bytes()==b'corrupt'
    assert c.refresh(tmp_path,http=HTTP(DAYS),now=NOW)['paired_ready'] is False

def test_missing_weekday_not_success(tmp_path):
    root=tmp_path/'data/h190';seed(root)
    out=c.refresh(tmp_path,http=HTTP(DAYS[:-1]),now=NOW)
    assert not out['paired_ready'] and out['reason']=='H190_TODAY_CALENDAR_NOT_CONFIRMED' and out['refresh']=='SOURCE_PENDING'

def test_http_code_only(tmp_path):
    class Bad(HTTP):
        def get(self,*a,**k):raise RuntimeError('HTTP 503')
    seed(tmp_path/'data/h190');x=c.refresh(tmp_path,http=Bad(DAYS),now=NOW)
    assert x['errors']=={'calendar:2026-12':'HTTP_503'} and not x['paired_ready']

def test_one_market_failure(tmp_path):
    seed(tmp_path/'data/h190');out=c.refresh(tmp_path,http=HTTP(DAYS,ar.URLS['TPEX']),now=NOW)
    assert out['ready'] and not out['paired_ready'] and out['markets']['TWSE']['status']=='VERIFIED' and out['markets']['TPEX']['status']=='QUOTE_MISSING'

@pytest.mark.parametrize('ready',[True,False])
def test_page08_refresh_isolated(tmp_path,monkeypatch,ready):
    import godpick_h259r9_learning_center as page
    import godpick_auto_scheduler as s
    import godpick_auto_update_tasks as t
    monkeypatch.setattr(s,'_acquire_lock',lambda:(True,''));release=Mock();monkeypatch.setattr(s,'_release_lock',release);monkeypatch.setattr(s,'_touch_lock',lambda *a:None)
    auth=Mock(side_effect=AssertionError('must not read history'));full=Mock(side_effect=AssertionError('must not write models'))
    monkeypatch.setattr(t,'_ensure_records_authority_safe',auth);monkeypatch.setattr(t,'task_feedback_learning',full);monkeypatch.setattr(t,'BASE_DIR',tmp_path)
    monkeypatch.setattr(c,'latest_quote_status',lambda *a:{'ready':False,'latest':'2026-12-11'})
    refresh=Mock(return_value={'paired_ready':ready,'errors':{},'markets':{'TWSE':{'status':'VERIFIED','rows':700},'TPEX':{'status':'VERIFIED' if ready else 'QUOTE_MISSING','rows':650 if ready else None}}});monkeypatch.setattr(c,'refresh',refresh)
    assert page.status(page.execute('archive_refresh'))=='BLOCKED';refresh.assert_not_called()
    result=page.execute('archive_refresh',maintenance_confirmed=True)
    assert result['warning']==(not ready) and result['details']['archive_refresh']['remote_persistence']=='NOT_ATTEMPTED'
    auth.assert_not_called();full.assert_not_called();release.assert_called_once()
    st=FakeStreamlit(result);page.render(st);assert st.download['file_name']=='H259R16_AI_Learning_Diag.json'

@pytest.mark.parametrize('ready,expected',[(True,0),(False,2)])
def test_cli_today_no_false_success(tmp_path,monkeypatch,ready,expected):
    import tools.h190_market_archive as cli
    monkeypatch.setattr(cli,'collect_session',lambda *a:{'status':'CALENDAR_NO_SESSION_REVIEW','errors':{}})
    monkeypatch.setattr(c,'latest_quote_status',lambda *a:{'paired_ready':ready})
    monkeypatch.setattr(sys,'argv',['h190_market_archive.py','today','--root',str(tmp_path)])
    assert cli.main()==expected

@pytest.mark.parametrize('ready,expected',[(True,0),(False,2)])
def test_cli_check_session(tmp_path,monkeypatch,ready,expected):
    import tools.h190_market_archive as cli
    monkeypatch.setattr(c,'latest_quote_status',lambda *a:{'paired_ready':ready})
    monkeypatch.setattr(sys,'argv',['h190_market_archive.py','check-session','--root',str(tmp_path)])
    assert cli.main()==expected

def test_weekend_uses_confirmed_friday(tmp_path):
    root=tmp_path/'data/h190';seed(root)
    for market in ar.URLS:
        ar.save_day(root,ar.parse_daily(raw(DAYS[-2],market),market,DAYS[-2],observed_at=OLD.isoformat()))
    result=c.latest_quote_status(root,OLD)
    assert result['paired_ready'] and result['latest']==DAYS[-2]
