from l_sweep2 import *
import json
C = {}
for r in json.load(open("local_cands_1km.json",encoding="utf-8")):
    if r["dist"] <= 250: C[(r["property_id"], r["hotel_id"])] = r
acc = [(p, decide(p)) for p in lst]
acc = [(p, d) for p, d in acc if d[0]]
from collections import Counter
print("accepted:", len(acc), " n_rooms of accepted:", Counter(d[3]["n_rooms"] for p, d in acc))
for p, d in acc:
    if d[3]["n_rooms"] >= 2:
        c = C[(p, d[0])]
        print(f"  nr={d[3]['n_rooms']} s={d[1]:.2f} A={d[3]['atitle'][:45]!r} B={d[3]['bname_raw'][:45]!r}\n        rooms={c['brooms'][:6]} guests={c['bguests'][:6]}")
