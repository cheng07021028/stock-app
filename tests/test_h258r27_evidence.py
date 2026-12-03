from datetime import datetime,timedelta
import json,copy
from pathlib import Path
import pytest
import godpick_h258r27_evidence as e
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as rec
from godpick_h250r2_nday import Calendar,TZ
from tools import h258r22_publish_archive as pub
import test_h250r7_tracking as t
import test_h258r19_market_scope as tr
import test_h258r22_root_recovery as old
CFG=dict(old.CFG,h258r27_evidence=True)

def provider(a,ident,factor=.5,market=None):
    from godpick_h258r19_market_scope import routed_archive
    _,m,c,_=ident; q=routed_archive(a,ident).quotes[m,c]
    return {'symbol':c+('.TW' if (market or m)=='TWSE' else '.TWO'),'sha256':'a'*64,'bars':{d:(v*factor,v*factor) for d,v in q.items()}}

def test_full_session_normalized_candidate_and_replay():
    a=t.archive();row=t.row();i=r.identity(row,a.cal.now);p=provider(a,i)
    patch,stats,_=rec.plan([row],a,r.TASKS[0],100,CFG,lambda *_:p)
    assert stats['ADJUSTED_CONSTANT_SCALE_VERIFIED']==1 and stats['ADJUSTED_PENDING']==0
    result=dict(row,**patch['A']);assert result[r.ADJ_VALUE]==19 and r.adjusted_proof_valid(result,a,i)
    assert result['目前損益幅%']==20 and result['推薦價格']==100
    doc=json.loads(result[r.ADJ_PROOF]);doc['sessions'][2][1]+=1;result[r.ADJ_PROOF]=r.compact(doc)
    assert not r.adjusted_proof_valid(result,a,i)

@pytest.mark.parametrize('change',['one_bad','missing','wrong_code','time','factor_changes','negative'])
def test_reject_incomplete_or_mixed_basis(change):
    a=t.archive();row=t.row();i=r.identity(row,a.cal.now);p=provider(a,i)
    if change=='one_bad':p['bars'][t.DAYS[2]]=(60,51)
    if change=='missing':p['bars'].pop(t.DAYS[2])
    if change=='wrong_code':p['symbol']='2317.TW'
    if change=='time':p['bars'].pop(a.latest)
    if change=='factor_changes':p['bars'][t.DAYS[-1]]=(119,119)
    if change=='negative':p['bars'][t.DAYS[2]]=(51,-1)
    assert not e.scaled_delta(row,a,i,p)[0]

def test_cross_transfer_new_symbol_whole_history():
    a=tr.transfer_archive();row=tr.transfer_row();i=r.identity(row,a.cal.now);calls=[]
    p=provider(a,i,1,market='TWSE')
    def fetch(m,c,*args):calls.append((m,c));return p
    patches,stats,_=rec.plan([row],a,r.TASKS[0],100,CFG,fetch)
    assert calls==[('TWSE','5236')] and stats['ADJUSTED_PENDING']==0
    result=dict(row,**patches['A']);assert r.adjusted_proof_valid(result,a,i)
    assert json.loads(result[r.ADJ_PROOF])['market_route']['code']=='5236'
    assert result['市場別']=='上櫃'
    a.markets['TPEX'].pop(a.latest);assert not r.adjusted_proof_valid(result,a,i)

def test_r27_old_mismatch_reprobe_once():
    a=t.archive();row=old.legacy_attempt(t.row(),a,revision='R22');i=r.identity(row,a.cal.now);p=provider(a,i);p['bars'].pop(a.latest)
    patches,s,_=rec.plan([row],a,r.TASKS[0],100,CFG,lambda *_:p)
    assert s['ADJUSTED_SYMBOLS_ATTEMPTED']==1 and json.loads(patches['A'][rec.ATTEMPT])['probe_revision']=='R27'
    _,s,_=rec.plan([dict(row,**patches['A'])],a,r.TASKS[0],100,CFG,lambda *_:pytest.fail('no repeated cooldown bypass'))
    assert s['ADJUSTED_SYMBOLS_ATTEMPTED']==0

def conversion_archive():
    now=datetime(2026,9,4,21,tzinfo=TZ);days=['2026-08-21','2026-08-24','2026-09-03','2026-09-04'];cal=Calendar({'2026-08':set(days[:2]),'2026-09':set(days[2:])},{'2026-08':now,'2026-09':now},now)
    return r.Archive(cal,{('TPEX','5371'):[(days[0],100,101,99,100)],('TPEX','3718'):[(days[2],108,111,107,110),(days[3],110,113,109,112)]},{m:{d:1 for d in days} for m in ('TWSE','TPEX')})

def test_conversion_estimate_only_and_stop_gap():
    a=conversion_archive();row=t.row(股票代號='5371',市場別='上櫃',推薦日期='2026-08-21');i=r.identity(row,a.cal.now)
    p,s,_=rec.plan([row],a,r.TASKS[0],100,CFG,lambda *_:pytest.fail('no provider for stopped symbol'))
    diag=json.loads(p['A'][rec.GAP_FIELDS[0]]);assert diag['lifecycle_valuation']['price_return_pct']==12 and s['SUCCESSOR_VALUATION_VERIFIED']==1 and s['QUOTE_PENDING']==1
    assert r.ADJ_PROOF not in p['A'] and r.RAW_PROOF not in p['A']
    assert r.hits_delta(row,a,i)[1]=='QUOTE_PENDING'
    a.quotes['TWSE','3718']={a.latest:112};assert e.conversion_review(row,a,i)['status']=='LIFECYCLE_CONFLICT'

def esb_raw(code='7853'):
    return {'code':code,'fields':['日期','最後成交價','最高成交價','最低成交價','成交股數'],'data':[['115/11/02','42','45','40','1,000']]}

def test_esb_receipt_and_publication(tmp_path):
    a=t.archive();a.markets={m:{d:1 for d in t.DAYS} for m in ('TWSE','TPEX')};items=[dict(market='TPEX',code='7853',day=t.DAYS[0])]
    class HTTP:
        def get(self,*args,**kw):return type('Response',(),{'status_code':200,'json':lambda self:esb_raw()})()
    reviews,s=e.collect_esb(items,a,tmp_path,http=HTTP());assert s['esb_verified_targets']==1 and s['esb_requests']==1
    assert reviews['TPEX',t.DAYS[0],'7853']['esb_last']==42
    paths=list(tmp_path.glob('data/h190/esb_r27/*/*/*.gz'));assert len(paths)==1 and pub.ALLOW.fullmatch(paths[0].relative_to(tmp_path).as_posix())
    assert e.verify_receipt(paths[0],a.cal.now)['rows'][t.DAYS[0]][0]==42
    assert ('TPEX','7853') not in a.bars
    _,s=e.collect_esb(items,a,tmp_path,http=object());assert s['esb_requests']==0 and s['esb_verified_targets']==1

@pytest.mark.parametrize('change',['mean','code','day','dup','zero'])
def test_esb_invalid_sources_rejected(change):
    raw=esb_raw()
    if change=='mean':raw['fields'][1]='成交均價'
    if change=='code':raw['code']='7854'
    if change=='day':raw['data'][0][0]='115/10/02'
    if change=='dup':raw['data']*=2
    if change=='zero':raw['data'][0][-1]='0'
    with pytest.raises(ValueError):e.parse_esb(raw,'7853','2026-11',t.NOW)
