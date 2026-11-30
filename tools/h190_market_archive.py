# -*- coding: utf-8 -*-
from pathlib import Path
import argparse,json,sys
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from godpick_h190_market_archive import collect,inspect,collect_session

def main():
    p=argparse.ArgumentParser(description='H190 date-batch official history collector / read-only inspection')
    p.add_argument('action',choices=('collect','inspect','today','check-calendar'))
    p.add_argument('--root',type=Path,default=ROOT/'data'/'h190')
    p.add_argument('--budget',type=int,default=24)
    args=p.parse_args()
    if args.action=='check-calendar':
        from datetime import datetime
        from godpick_h190_market_archive import TZ
        from godpick_h258_calendar import status
        result=status(args.root,datetime.now(TZ));print(json.dumps(result,ensure_ascii=False,indent=2));return 0 if result['ready'] else 2
    if args.action=='today':
        result=collect_session(args.root);print(json.dumps(result,ensure_ascii=False,indent=2));return 2 if result['errors'] else 0
    if args.action=='collect':
        result=collect(args.root,budget=args.budget)
        print(json.dumps(result,ensure_ascii=False,indent=2))
    else: result=None
    summary=inspect(args.root)
    print(json.dumps(summary,ensure_ascii=False,indent=2))
    # A partial run is a warning, not complete success. Still publish valid immutable days.
    return 2 if summary['read_errors'] or (result is not None and (result['errors'] or not summary['paired_verified_sessions'])) else 0
if __name__=='__main__':raise SystemExit(main())
