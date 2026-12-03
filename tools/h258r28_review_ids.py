"""Read-only offline ID proposal. No network, no authority mutation."""
import argparse,json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from godpick_h258r28_actions import duplicate_review

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('source',type=Path);p.add_argument('output',type=Path);args=p.parse_args()
    if args.source.resolve()==args.output.resolve():p.error('output must not overwrite source')
    rows=json.loads(args.source.read_text('utf-8-sig'))
    if not isinstance(rows,list) or not all(isinstance(x,dict) for x in rows):p.error('source must be canonical list of records')
    report=duplicate_review(rows)
    # exclusive create only; never overwrite a prior audit or records file
    with args.output.open('x',encoding='utf-8') as f:json.dump(report,f,ensure_ascii=False,indent=2,allow_nan=False)
    print(json.dumps({k:v for k,v in report.items() if k!='items'},ensure_ascii=False))
if __name__=='__main__':main()
