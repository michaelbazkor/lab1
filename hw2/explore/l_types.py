import json, re, csv
from collections import Counter
A = {}
for r in json.load(open("local_airbnb_ours.json",encoding="utf-8")): A.setdefault(r["property_id"], []).append(r)
dom = Counter(re.search(r"airbnb\.([a-z.]+)/", r[0]["url"] or "x").group(1) if re.search(r"airbnb\.([a-z.]+)/", r[0]["url"] or "") else None for r in A.values())
print("url domains (first row):", dom.most_common(12))
first = Counter()
for rows in A.values():
    for r in rows:
        try: di = json.loads(r["description_items"] or "[]")
        except: di = []
        first[re.sub(r"[:\s].*","", di[0]) if di else None] += 0
    r = rows[0]
    try: di = json.loads(r["description_items"] or "[]")
    except: di = []
    first[(di[0].split(" in ")[0] if di else None)] += 1
print("description_items[0] prefix:", first.most_common(40))
print("listing_name samples:", Counter((r[0]["listing_name"] or "").split(" in ")[0] for r in A.values()).most_common(25))
print("titles null:", sum(1 for r in A.values() if not r[0]["listing_title"]), " guests null:", sum(1 for r in A.values() if not r[0]["guests"]))
print("title len hist >=48:", sum(1 for r in A.values() if len(r[0]["listing_title"] or "")>=48), "max len", max(len(r[0]["listing_title"] or "") for r in A.values()))
# does each id have at least one english row?
print("ids with an airbnb.com row:", sum(1 for rows in A.values() if any("airbnb.com/" in (r["url"] or "") for r in rows)))
C = json.load(open("local_cands_1km.json",encoding="utf-8"))
c = [r for r in C if r["dist"]<=250]
print("booking availability size (cands<=250m):", Counter(len(r["brooms"] or []) for r in c).most_common(10))
print("bguests null inside:", sum(1 for r in c if r["bguests"] and None in r["bguests"]), "empty avail:", sum(1 for r in c if not r["brooms"]))
