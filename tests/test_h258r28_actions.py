from datetime import datetime
from pathlib import Path
import copy,json,pytest
import godpick_h258r28_actions as act
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as rec
import godpick_h250r6_monitor as monitor
import godpick_h190_market_archive as ar
from tools import h258r22_publish_archive as pub
import test_h250r7_tracking as t
import test_h258r27_evidence as old

def archive():
    a=t.archive();a.markets={m:{d:1 for d in a.cal.days} for m in ('TWSE','TPEX')};return a

def raw(start='2026-11-01',end='2026-11-27'):
    def fmt(d):
        y,m,day=map(int,d.split('-'));return f'{y-1911}年{m:02d}月{day:02d}日'
    return {'stat':'OK','title':f'{fmt(start)} 至 {fmt(end)} 除權除息計算結果表','fields':['資料日期','股票代號','除權息前收盤價','除權息參考價','權/息'], 'data':[['115年11月03日','2330','100','95','息']]}

class HTTP:
    def __init__(self,obj):self.obj=obj;self.calls=[]
    def get(self,url,**kwargs):
        self.calls.append((url,kwargs));return type('Response',(),{'status_code':200,'json':lambda _:self.obj})()

def test_collect_cache_review_publish(tmp_path):
    a=archive();h=HTTP(raw());rows=[t.row()]
    index,s=act.collect(rows,a,tmp_path,http=h,live=True)
    assert s['ACTION_REPORT_REQUESTS']==1 and s['ACTION_REPORTS_VERIFIED']==1
    assert h.calls[0][1]['params']['startDate']=='20261101'
    rev=act.review(a,r.identity(rows[0],a.cal.now),index)
    assert rev['status']=='ACTION_EVENT_CORROBORATED' and rev['events'][0]['reference_ratio']==.95
    assert rev['events'][0]['prior_official_close']==100 and rev['events'][0]['event_official_close']==101
    path=next(tmp_path.glob('data/h190/actions_r28/*/*/*.gz'));assert pub.ALLOW.fullmatch(path.relative_to(tmp_path).as_posix())
    assert act.verify_receipt(path,a.cal.now)['events'][0]['code']=='2330'
    idx,s=act.collect(rows,a,tmp_path,http=h,live=True);assert len(h.calls)==1 and idx==index and not s.get('ACTION_REPORT_REQUESTS')
    # Publish branch validates exact archive receipt; no quote changes.
    target=tmp_path/'target';target.mkdir()
    from unittest.mock import patch
    with patch.object(ar,'_index',return_value=({}, {}, {}, [])):
        assert pub.copy_public(tmp_path,target,[path.relative_to(tmp_path).as_posix()],a.cal.now)
        assert act.verify_receipt(target/path.relative_to(tmp_path),a.cal.now)['events']==act.verify_receipt(path,a.cal.now)['events']

@pytest.mark.parametrize('bad',['wrong_title','range','outside','duplicate','fields','empty','invalid_value','unknown_kind','wrong_code','bad_stat'])
def test_bad_receipt(bad):
    v=raw();a=archive()
    if bad=='wrong_title':v['title']=v['title'].replace('除權除息計算結果','預告')
    if bad=='range':v['title']=raw(end='2026-11-26')['title']
    if bad=='outside':v['data'][0][0]='115年10月03日'
    if bad=='duplicate':v['data']*=2
    if bad=='fields':v['fields'][3]='開盤價'
    if bad=='empty':v['data']=[]
    if bad=='invalid_value':v['data'][0][3]='-'
    if bad=='unknown_kind':v['data'][0][4]='分割'
    if bad=='wrong_code':v['data'][0][1]='abc'
    if bad=='bad_stat':v['stat']='error'
    with pytest.raises(ValueError):act.receipt(v,'TWSE','2026-11-01','2026-11-27',a.cal.now)

def test_missing_conflicting_and_wrong_market(tmp_path):
    a=archive();ident=r.identity(t.row(),a.cal.now);h=HTTP(raw());idx,_=act.collect([t.row()],a,tmp_path,http=h,live=True)
    assert act.review(a,ident,{})['status']=='ACTION_REVIEW_PENDING'
    a.quotes['TWSE','2330'][t.DAYS[0]]=99
    assert act.review(a,ident,idx)['events'][0]['status']=='ACTION_ANCHOR_PENDING'
    a.quotes['TWSE','2330'][t.DAYS[0]]=100;a.quotes['TPEX','2330']={t.DAYS[1]:101}
    assert act.review(a,ident,idx)['events'][0]['status']=='ACTION_ANCHOR_PENDING'
    idx['TWSE','2330'][t.DAYS[1],'息',100,96]={'b'*64}
    assert act.review(a,ident,idx)['events'][0]['status']=='ACTION_REPORT_CONFLICT'

def test_diagnostics_no_false_success_or_legacy_overwrite(tmp_path):
    a=archive();row=t.row();idx,s=act.collect([row],a,tmp_path,http=HTTP(raw()),live=True)
    p=old.provider(a,r.identity(row,a.cal.now));p['bars'][a.latest]=(119,119) # nonconstant raw ratio
    patches,stats,_=rec.plan([row],a,r.TASKS[0],100,dict(old.CFG,_h258r28_index=idx,_h258r28_stats=s),lambda *_:p)
    assert stats['ACTION_EVENT_CORROBORATED']==1 and stats['ADJUSTED_PENDING']==1
    assert r.ADJ_PROOF not in patches['A'];assert '目前損益幅%' not in patches['A']
    diag=json.loads(patches['A'][rec.GAP_FIELDS[0]]);assert diag['corporate_action_review']['events'][0]['status']=='ACTION_EVENT_CORROBORATED'
    assert diag['adjusted']=='OFFICIAL_RAW_MISMATCH'
    import pandas as pd
    df=rec.diagnostic_details(pd.DataFrame([dict(row,**patches['A'])]));assert 'R28除權息事件核對' in df.columns
    assert 'ACTION_EVENT_CORROBORATED' in df.iloc[0]['R28除權息事件核對']

def test_duplicate_review_preserves_rows_and_no_missing_date_inference():
    rows=[t.row('A',推薦模式='股神推薦'),t.row('A',推薦模式='股神推薦',推薦日期=t.DAYS[1]),t.row('A',推薦模式='股神推薦',推薦日期='',建立時間=t.DAYS[2],其他=float('nan')),t.row('B',推薦模式='股神推薦',推薦日期=t.DAYS[2])]
    before=act._review_digest(rows);review=act.duplicate_review(rows)
    assert review['affected_rows']==3 and review['duplicate_groups']==1 and review['proposed']==2 and review['manual_review']==1
    assert review['items'][2]['proposed_id']=='' and review['applied'] is False
    assert review==act.duplicate_review(rows) and act._review_digest(rows)==before
    assert len({x['proposed_id'] for x in review['items'][:2]})==2
    rows.append(dict(rows[0],record_id='C'));assert act.duplicate_review(rows)['proposed']==1

def test_blocked_monitor_and_counts():
    msg='R10 推薦後績效：08歷史權威未核實或無歷史；禁止回寫｜H258R28 本機參考ID衝突組 6／涉及 30／人工核對 6'
    assert '涉及 30' in monitor.safe_tracking_message(r.TASKS[0],msg)
    msg='R10 推薦後績效｜08權威 1796 筆｜永久確認 0 筆｜H258R28｜ACTION_REPORT_REQUESTS 2、ACTION_EVENT_CORROBORATED 4'
    s=monitor.safe_tracking_message(r.TASKS[0],msg);assert 'H258R28' in s and '除權息報表查詢 2' in s and '事件核對紀錄 4' in s
