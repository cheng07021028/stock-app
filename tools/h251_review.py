#!/usr/bin/env python3
"""Read-only H251 report; output directory must be explicitly supplied."""
import argparse,json,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from godpick_h251_shadow_learning import run,excel

def main():
    p=argparse.ArgumentParser();p.add_argument('--root',type=Path,default=ROOT);p.add_argument('--out',type=Path,required=True);p.add_argument('--asof');a=p.parse_args()
    r=run(a.root,a.asof);a.out.mkdir(parents=True,exist_ok=True)
    (a.out/'H251_ShadowLearning.xlsx').write_bytes(excel(r));(a.out/'H251_review.json').write_text(json.dumps(r,ensure_ascii=False,allow_nan=False,indent=2),'utf-8')
    print(json.dumps({k:v for k,v in r.items() if k not in ('reviews','windows')},ensure_ascii=False))
    return 0
if __name__=='__main__':raise SystemExit(main())
