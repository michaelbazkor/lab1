import json, csv, statistics as st
C = json.load(open("local_cands_1km.json",encoding="utf-8"))
lab = {r["property_id"]: r["hotel_id"] for r in csv.DictReader(open("../q2_labeled.csv", encoding="utf-8"))}
by = {}
for r in C: by.setdefault(r["property_id"], []).append(r)
true = {(p,h) for p,h in lab.items() if h}
for R in (50,100,150,200,300,500,1000):
    n = [sum(1 for r in by.get(p,[]) if r["dist"]<=R) for p in set(by)|set(lab)]
    allids = 2060
    cnts = sorted(sum(1 for r in by.get(p,[]) if r["dist"]<=R) for p in by)
    cnts += [0]*(allids-len(cnts)); cnts.sort()
    rec = sum(1 for p,h in true if any(r["hotel_id"]==h and r["dist"]<=R for r in by.get(p,[])))
    print(f"R={R:5}m pairs={sum(cnts):7} mean={st.mean(cnts):7.1f} median={st.median(cnts):5} p90={cnts[int(.9*len(cnts))]:5} max={cnts[-1]:5} zero={sum(c==0 for c in cnts):4}  recall={rec}/30")
