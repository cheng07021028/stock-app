import copy
import pytest
import godpick_h258r27_evidence as esb
import godpick_h258r28_actions as act
import godpick_h258r31_page10 as page
import test_h258r27_evidence as e
import test_h250r7_tracking as t
import test_h258r28_actions as a

def test_esb_calendar_year_is_not_stock_code():
    raw=e.esb_raw();raw['title']='7853 2026/11/01 至 2026/11/30 興櫃個股歷史行情'
    assert esb.parse_esb(raw,'7853','2026-11',t.NOW)[t.DAYS[0]][0]==42
    raw['title']+=' 7854'
    with pytest.raises(ValueError,match='ESB_IDENTITY_UNPROVEN'):esb.parse_esb(raw,'7853','2026-11',t.NOW)

def test_esb_group_error_is_reported_without_positive_evidence(tmp_path):
    archive=t.archive();archive.markets={m:{d:1 for d in t.DAYS} for m in ('TWSE','TPEX')}
    raw=e.esb_raw();raw['fields'][1]='成交均價'
    items=[dict(market='TPEX',code='7853',day=t.DAYS[0])]
    h=a.HTTP(raw)
    reviews,stats=esb.collect_esb(items,archive,tmp_path,http=h)
    assert stats['esb_source_reasons']=={'ESB_FIELDS_UNPROVEN':1}
    assert stats['esb_group_results']=={'7853_2026_11':'ESB_FIELDS_UNPROVEN'}
    assert stats['esb_verified_targets']==0 and not list(tmp_path.rglob('*.gz'))
    assert page._public_details(stats)['esb_group_results']==stats['esb_group_results']

def test_action_title_alias_retains_strict_range():
    raw=a.raw();raw['title']=raw['title'].replace('除權除息','除權息');now=a.archive().cal.now
    assert len(act.parse_report(raw,'TPEX','2026-11-01','2026-11-27',now))==1
    with pytest.raises(ValueError,match='ACTION_RANGE_UNPROVEN'):act.parse_report(raw,'TPEX','2026-11-01','2026-11-26',now)

@pytest.mark.parametrize('kind,reason',[('date','ACTION_ROW_DATE_OUTSIDE_RANGE'),('code','ACTION_ROW_CODE_UNSUPPORTED'),('duplicate','ACTION_ROW_DUPLICATE_KEY')])
def test_action_rejection_precise(kind,reason):
    raw=a.raw();now=a.archive().cal.now
    if kind=='date':raw['data'][0][0]='115/10/02'
    elif kind=='code':raw['data'][0][1]='abc'
    else:raw['data']*=2
    with pytest.raises(ValueError,match=reason):act.parse_report(raw,'TWSE','2026-11-01','2026-11-27',now)

def test_action_window_error_retained(tmp_path,monkeypatch):
    monkeypatch.setattr(act,'_WINDOW_ATTEMPTS',{})
    raw=a.raw();raw['data'][0][1]='abc'
    ix,s=act.collect([t.row()],a.archive(),tmp_path,http=a.HTTP(raw),live=True)
    assert not ix and s['ACTION_WINDOW_TWSE_2026_11_ACTION_ROW_CODE_UNSUPPORTED']==1
    assert s.get('ACTION_REPORTS_VERIFIED',0)==0
