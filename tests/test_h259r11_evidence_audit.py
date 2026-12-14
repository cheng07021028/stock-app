import copy,json
from datetime import datetime
from zoneinfo import ZoneInfo
from godpick_h259r11_evidence_audit import audit
from godpick_h250r10_recovery import GAP_FIELDS,VERSION
from godpick_h250r2_nday import VERSION as PROOF_VERSION
NOW=datetime(2026,12,14,20,tzinfo=ZoneInfo('Asia/Taipei'))
def row(**kw):return {'record_id':'r','股票代號':'2330','市場別':'上市','推薦日期':'2026-12-07','推薦價格':100,**kw}
def test_states_and_no_mutation():
    r=row(**{GAP_FIELDS[1]:json.dumps({'version':VERSION,'audit_revision':'R13','periods':{'1':'VERIFIED','3':'QUOTE_PENDING','5':'NOT_DUE','10':'CALENDAR_GAP'}})})
    before=copy.deepcopy(r);a=audit([r],now=NOW);d=a['rows'][0]
    assert [d[f'T+{n}'] for n in (1,3,5,10,20)]==['SAVED_PROOF_INVALID','SAVED_QUOTE_PENDING','SAVED_NOT_DUE_RECHECK','SAVED_CALENDAR_GAP','NO_SAVED_PROOF']
    assert r==before and a['publication_day_counts']=={'2026-12-07':1}
def test_verified_and_duplicates():
    r=row(**{'H250R7_N日原價證據':json.dumps({'version':PROOF_VERSION,'identity':['r','TWSE','2330','2026-12-07'],'base':100,'basis':'H190_RAW_UNADJUSTED_PRICE_RETURN_NOT_NET','periods':{'1':{'target':'2026-12-08','close':103,'value':3.0}}}),'官方原價推薦後1日%':3.})
    a=audit([r],now=NOW);assert a['rows'][0]['T+1']=='SAVED_PROOF_VALID'
    assert audit([r,r],now=NOW)['row_status_by_horizon']['1']=={'IDENTITY_PENDING':2}
def test_invalid_projection_cap():
    a=audit([None,row(資料來源='最新推薦快照'),row(record_id='r2')],now=NOW,limit=1)
    assert a['truncated'] and a['displayed_rows']==1 and a['input_count']==3
    assert a['row_status_by_horizon']['1']=={'INVALID_ROW':1,'PROJECTION_EXCLUDED':1,'NO_SAVED_PROOF':1}
