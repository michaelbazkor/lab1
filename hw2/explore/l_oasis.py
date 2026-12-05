import json
C = json.load(open("local_cands_1km.json",encoding="utf-8"))
for r in C:
    if r["property_id"]=="52979132" and r["dist"]<50 and "asis" in (r["title"] or "").lower():
        print({k:r[k] for k in ("hotel_id","title","city","dist","bguests","brooms","url","review_score","number_of_reviews","managed_by")})
A=[r for r in json.load(open("local_airbnb_ours.json",encoding="utf-8")) if r["property_id"]=="52979132"]
for a in A: print(a["listing_title"], a["details"], a["ratings"], a["property_number_of_reviews"], a["url"], a["description"][:300])
