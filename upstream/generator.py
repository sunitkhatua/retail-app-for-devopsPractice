"""Fictional upstream business-event simulator, via the public upstream service API."""
import argparse
import random
import time
import uuid
import httpx
from integration.settings import env_required


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--count",type=int,default=20)
    p.add_argument("--interval",type=float,default=0.1)
    p.add_argument("--duplicates-every",type=int,default=0)
    p.add_argument("--prefix",default=None)
    p.add_argument("--seed",type=int,default=42)
    args=p.parse_args()
    if not 1<=args.count<=10000 or args.interval<0 or args.duplicates_every<0:
        p.error("count must be 1–10000; interval and duplicates-every must be non-negative")
    base=env_required("UPSTREAM_BASE_URL")
    token=env_required("UPSTREAM_API_TOKEN")
    rng=random.Random(args.seed)
    prefix=args.prefix or "SIM-"+uuid.uuid4().hex[:8]
    accepted=errors=0
    with httpx.Client(timeout=10,headers={"X-Service-Token":token}) as client:
        for i in range(1,args.count+1):
            body={"external_order_id":f"{prefix}-{i:06d}","order":{
                "customer":f"Fictional Buyer {i}","warehouse_id":rng.choice(["wh-east","wh-north","wh-south"]),
                "channel":rng.choice(["Online","Store","Wholesale"]),
                "items":[{"product_id":f"p{p:02d}","quantity":rng.randint(1,4)}
                         for p in rng.sample(range(1,13),rng.randint(1,3))]}}
            try:
                r=client.post(base.rstrip("/")+"/api/orders",json=body)
                if r.status_code==202:
                    accepted+=1
                    result=r.json()
                    print(f"accepted external={body['external_order_id']} event={result['event_id']}")
                    if args.duplicates_every and i%args.duplicates_every==0:
                        duplicate=client.post(base.rstrip("/")+"/api/orders",json=body)
                        print(f"duplicate replay HTTP {duplicate.status_code}")
                else:
                    errors+=1
                    print(f"rejected external={body['external_order_id']} HTTP {r.status_code}")
            except httpx.HTTPError:
                errors+=1
                print(f"transport error external={body['external_order_id']}")
            time.sleep(args.interval)
    print(f"accepted={accepted} errors={errors}")


if __name__=="__main__":
    main()
