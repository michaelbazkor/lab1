from l_sweep import *
T=0.75
n_dup=0; n_rej=0
for p in list(lab)+lst:
    fs = [f for f in cache[p] if not f["numc"] and not f["room"]]
    for f in fs: f["s"]=total(f)
    fs.sort(key=lambda f:(-f["s"],f["dist"],f["hid"]))
    if len(fs)>1 and fs[0]["s"]>=T and fs[0]["bname"]==fs[1]["bname"]:
        n_dup+=1
        if fs[0]["s"]-fs[1]["s"]<0.1: n_rej+=1
        if n_dup<=8:
            bb = {c["hotel_id"]:c for c in by[p]}
            for f in fs[:2]:
                c=bb[f["hid"]]; print(f"  {p} {'LAB='+lab[p] if p in lab else ''} hid={f['hid']} s={f['s']:.2f} d={f['dist']:.0f} nav={f['navail']} g={c['bguests']} title={c['title']!r} nrev={c['number_of_reviews']} url={(c['url'] or '')[:70]}")
print("listings whose top-2 share the same Booking name:", n_dup, " of which the margin rule rejects:", n_rej)
