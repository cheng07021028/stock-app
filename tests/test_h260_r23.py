"""R23 official closure integration, deterministic offline fixtures."""
from datetime import datetime,date,time
from unittest.mock import Mock,patch
import pytest
import godpick_market_calendar as c
import godpick_h258_calendar as cal
import godpick_h190_market_archive as ar
import godpick_h166_operational_readiness as ready
from test_h166_operational_readiness import context,status
from test_h258_calendar import payload,HTTP
from godpick_h243_taifex_web import expected
from godpick_h258r26_quote_truth import quote_rejection
from godpick_h260_r5_completion import verified_quote_wait
from godpick_h138_unattended_bridge import verified_eod
from godpick_h259r10_sample_truth import mature
from godpick_h195_command_center import expected_day
D=lambda s:datetime.fromisoformat(s+'+08:00')
@pytest.mark.parametrize('s',['2026-12-25T08:00:00','2026-12-25T22:30:00','2026-12-26T18:25:00','2026-12-27T22:30:00','2026-12-28T09:00:00'])
def test_shared_reference(s):
 now=D(s);assert c.expected_session(now).isoformat()==expected(now)==expected_day(now)==ready.expected_finished_session(now).isoformat()=='2026-12-24'
 assert ready.context_evidence(context('2026-12-24','2026-12-24','2026-12-24'),now)['verified']
 assert not ready.context_evidence(context('2026-12-23','2026-12-23','2026-12-23'),now)['verified']
@pytest.mark.parametrize('s',['2026-12-25T22:30:00','2026-12-26T18:25:00','2026-12-27T22:30:00','2026-12-28T09:00:00'])
def test_calendar_with_verified_previous_close(tmp_path,s):
 old=D('2026-12-24T22:00:00');now=D(s);cal.record(tmp_path,payload(['2026-12-23','2026-12-24'],old));v=cal.status(tmp_path,now)
 assert v['ready'] and v['latest']=='2026-12-24' and v['closure_basis']=='H260R23_PUBLISHED_CLOSURE'
 assert not cal.latest_quote_status(tmp_path,now)['paired_ready'] # never fabricate bars
 assert not cal.status(tmp_path,D('2026-12-28T22:00:00'))['ready']
def test_pair_recovery_no_holiday_calls(tmp_path):
 now=D('2026-12-25T22:00:00');http=HTTP(['2026-12-23','2026-12-24']);cal._ATTEMPTS.clear();out=cal.refresh(tmp_path,http=http,now=now)
 assert out['paired_ready'] and out['latest']=='2026-12-24' and out['requests']==3
 assert ar.collect_session(tmp_path/'data/h190',http=Mock(),now=now)['status']=='SKIPPED_HOLIDAY'
def test_prior_close_missing_stays_pending(tmp_path):
 now=D('2026-12-25T22:00:00');cal.record(tmp_path,payload(['2026-12-23'],now));assert not cal.status(tmp_path,now)['ready']
def test_invented_closed_day_rejected(tmp_path):
 now=D('2026-12-25T22:00:00');cal.record(tmp_path,payload(['2026-12-24','2026-12-25'],now));assert not cal.status(tmp_path,now)['ready']
def test_no_holiday_seal(tmp_path):
 assert verified_eod(tmp_path,date(2026,12,25),now=D('2026-12-25T22:00:00'))['status']=='CLOSED_HOLIDAY'
def test_quote_wait_retains_old_value():
 now=D('2026-12-25T22:00:00');q='2026-12-24';r='2026-12-25';reason=quote_rejection(100,q,'13:30:00',q,'13:30:00',r,r,verified_completed_day=q)
 assert reason=='WAIT_NEW_TRADE'
 assert verified_quote_wait(reason=reason,verified_day=q,quote_day=q,recommendation_day=r,old_day=q,old_price=100,now=now)
 assert not verified_quote_wait(reason=reason,verified_day='',quote_day=q,recommendation_day=r,old_day=q,old_price=100,now=now)
def test_readiness_preserves_historical_warning():
 now=D('2026-12-26T18:25:00');s=status(rec='BLOCKED',super_ai='WARNING',rec_date='2026-12-24');
 for k,v in s['jobs'].items():v.update(last_success_at='2026-12-24 22:00:00',last_run_at='2026-12-25 22:00:00')
 x=ready.evaluate_operational_readiness({'enabled':True},s,context('2026-12-24','2026-12-24','2026-12-24'),now)
 assert not any('super_ai_context' in v for v in x['blockers']) and s['jobs']['super_ai_context']['last_status']=='WARNING'
 # no independent seal means still not ready for recommendation
 assert any('07推薦' in v for v in x['blockers'])
def test_cross_year_and_lunar_new_year():
 assert c.expected_session(D('2027-01-01T22:00:00')).isoformat()=='2026-12-31'
 assert c.expected_session(D('2027-02-10T22:00:00')).isoformat()=='2027-02-01'
 assert c.expected_session(D('2027-02-11T22:00:00')).isoformat()=='2027-02-11'
 assert not mature(date(2026,12,24),date(2026,12,25),1,D('2026-12-26T22:00:00'))
 assert mature(date(2026,12,24),date(2026,12,28),1,D('2026-12-28T22:00:00'))
def test_scheduler_no_due_or_false_overdue():
 import godpick_auto_scheduler as s
 cfg=s.normalize_settings({'enabled':True,'weekdays_only':True}); now=D('2026-12-25T22:30:00');state={}
 result=s.scheduler_wakeup_decision(cfg,state,now)
 assert not result['should_dispatch'] and not result['due_jobs']
 rows=s.next_run_rows(cfg,state,now)
 assert rows and all('2026-12-25' not in str(r.get('下次執行','')) for r in rows)
 with patch.object(s,'load_settings',return_value=cfg),patch.object(s,'load_status',return_value={}):
  r=s.run_due_jobs(now=now,simulate=True)
 assert r['skipped'] and r['status']['last_wakeup_result']=='SKIPPED_HOLIDAY' and not r['executed']
