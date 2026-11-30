#!/usr/bin/env python3
from pathlib import Path
import argparse,json,sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from godpick_h206_market_gap import publish,workbook
from godpick_h252_rotation import excel as rotation_excel
from godpick_h253_resonance import excel as resonance_excel
from godpick_h254_growth import excel as growth_excel
from godpick_h255_counterproof import excel as counterproof_excel
from godpick_h256_risk_review import excel as risk_excel

def main():
    p=argparse.ArgumentParser();p.add_argument('--root',type=Path,default=Path(__file__).resolve().parents[1]);p.add_argument('--out',type=Path,required=True);a=p.parse_args();b=publish(a.root);a.out.mkdir(parents=True,exist_ok=True);health={k:v for k,v in b.items() if k not in ('rows','h208','h252','h253','h254','h255','h256')};recall=b.get('h208',{});health['h208']={k:v for k,v in recall.items() if k!='rows'};health['h208']['candidate_count']=len(recall.get('rows',[]));rotation=b.get('h252',{});health['h252']={k:v for k,v in rotation.items() if k not in ('rows','sectors')};health['h252']['candidate_count']=len(rotation.get('rows',[]));(a.out/'H252_Rotation.xlsx').write_bytes(rotation_excel(rotation)) if all(k in rotation for k in ('rows','sectors','coverage','errors')) else None;resonance=b.get('h253',{});health['h253']={k:v for k,v in resonance.items() if k!='rows'};health['h253']['candidate_count']=len(resonance.get('rows',[]));(a.out/'H253_Resonance.xlsx').write_bytes(resonance_excel(resonance)) if all(k in resonance for k in ('rows','daily','coverage','counts','errors')) else None;growth=b.get('h254',{});health['h254']={k:v for k,v in growth.items() if k not in ('rows','forecasts')};health['h254']['candidate_count']=len(growth.get('rows',[]));(a.out/'H254_Growth.xlsx').write_bytes(growth_excel(growth)) if all(k in growth for k in ('rows','forecasts','coverage','counts','errors')) else None;counterproof=b.get('h255',{});health['h255']={k:v for k,v in counterproof.items() if k!='rows'};health['h255']['candidate_count']=len(counterproof.get('rows',[]));(a.out/'H255_Counterproof.xlsx').write_bytes(counterproof_excel(counterproof)) if all(k in counterproof for k in ('rows','history','coverage','counts','errors')) else None;risk=b.get('h256',{});health['h256']={k:v for k,v in risk.items() if k not in ('rows','plans','models')};(a.out/'H256_RiskReview.xlsx').write_bytes(risk_excel(risk)) if all(k in risk for k in ('rows','plans','models','counts','errors')) else None;(a.out/'health.json').write_text(json.dumps(health,ensure_ascii=False,indent=2),'utf-8');(a.out/'H206_MarketGap.xlsx').write_bytes(workbook(b));print(b['status'],b['day'],len(b['rows']));return 0
if __name__=='__main__':raise SystemExit(main())
