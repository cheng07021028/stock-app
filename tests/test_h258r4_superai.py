"""H258-R4: bounded official report fallback and paused-batch isolation.
All network replies are synthetic, with report shape/values based on 2026-11-30
TAIFEX public PCR and institutional futures tables; never write real authority.
"""
from datetime import datetime
from zoneinfo import ZoneInfo
from pathlib import Path
import copy
import godpick_h243_taifex_web as web
import godpick_h158_taifex_openapi as api
import godpick_auto_scheduler as sched

NOW=datetime(2026,11,30,23,35,tzinfo=ZoneInfo('Asia/Taipei'))
DAY='2026-11-30'
PCR='''<h2>臺指選擇權(TXO)Put/Call Ratios 統計表</h2><table><tr><th>日期</th><th>賣權成交量</th><th>買權成交量</th><th>買賣權成交量比率%</th><th>賣權未平倉量</th><th>買權未平倉量</th><th>買賣權未平倉量比率%</th></tr><tr><td>2026/11/30</td><td>120,277</td><td>123,283</td><td>97.56</td><td>68,306</td><td>113,015</td><td>60.44</td></tr></table>'''
FUT='''<p>單位：口數；千元 日期2026/11/30</p><table><thead><tr><th rowspan="3">序號</th><th rowspan="3">商品<br>名稱</th><th rowspan="3">身份別</th><th colspan="6">交易口數與契約金額</th><th colspan="6">未平倉餘額</th></tr><tr><th colspan="2">多方</th><th colspan="2">空方</th><th colspan="2">多空淨額</th><th colspan="2">多方</th><th colspan="2">空方</th><th colspan="2">多空淨額</th></tr><tr>'''+('<th>口數</th><th>契約<br>金額</th>'*6)+'''</tr></thead><tbody><tr><td>1</td><td>臺股期貨</td><td>外資</td><td>68,310</td><td>547,601,243</td><td>70,764</td><td>568,322,497</td><td>-2,454</td><td>-20,721,254</td><td>8,387</td><td>69,224,365</td><td>118,370</td><td>976,605,494</td><td>-109,983</td><td>-907,381,129</td></tr></tbody></table>'''
class Response:
    status_code=200
    def __init__(self, text): self.text=text; self.content=text.encode()
    def raise_for_status(self): pass

def test_public_table_shapes():
    assert web.parse_pcr_html(PCR,DAY)['PCR未平倉量比%']==60.44
    assert web.parse_futures_html(FUT,DAY)['外資臺指期未平倉淨口數']==-109983

def test_stale_primary_official_export_repairs_both():
    seen=[]
    def get(url,**kw):
        seen.append((url,kw))
        body=PCR if url in (web.PCR_URL,web.PCR_REPORT_URL) else FUT
        return Response(body if url.endswith('Excel') else body.replace('2026/11/30','2026/11/27'))
    old={'TAIFEX_PCR資料日期':'2026-11-27','PCR成交量比%':82.07,'PCR未平倉量比%':46.67}
    original=copy.deepcopy(old)
    got,diag=web.fallback(old,get=get,now=NOW)
    assert old==original and api.complete(got,NOW),diag
    assert got['TAIFEX_PCR資料日期']==DAY==got['TAIFEX期貨資料日期']
    assert len(seen)==4 and all('2026/11/30' in call[1]['params'].values() for call in seen)
    assert all('no-cache'==call[1]['headers']['Cache-Control'] for call in seen)

def test_no_fabrication_when_all_reports_stale():
    calls=[]
    def get(url,**kw):
        calls.append(url)
        return Response((PCR if 'pcRatio' in url else FUT).replace('2026/11/30','2026/11/27'))
    got,diag=web.fallback({},get=get,now=NOW)
    assert not api.complete(got,NOW) and not got and len(calls)==4
    assert all('未核實' in d and DAY in d for d in diag)

def test_wrong_arithmetic_even_export_rejected():
    def get(url,**kw):
        return Response(PCR.replace('97.56','99.99') if 'pcRatio' in url else FUT.replace('-109,983','-109,982'))
    got,_=web.fallback({},get=get,now=NOW)
    assert not got

def test_paused_is_not_healthy_live_worker():
    cfg=copy.deepcopy(sched.DEFAULT_SETTINGS)
    active={'mode':'force_all','current_job':'godpick_recommendation','pending_jobs':['godpick_recommendation'],'last_progress_at':'2026-11-30 23:25:00','paused_at':'2026-11-30 23:26:00'}
    status={'active_run':active,'jobs':{},'completed_run_keys':[]}
    assert not sched.scheduler_wakeup_decision(cfg,status,NOW)['active_healthy']
    assert status['active_run']==active
    rows=sched.next_run_rows(cfg,status,NOW)
    assert not any('執行中' in str(r) for r in rows)
    active.pop('paused_at')
    assert sched.scheduler_wakeup_decision(cfg,status,NOW)['active_healthy']

def test_health_page_separates_paused_history():
    src=(Path(__file__).resolve().parents[1]/'pages/17_系統健康檢查.py').read_text()
    assert 'and not _paused_batch' in src and '不視為 Worker 卡住' in src
