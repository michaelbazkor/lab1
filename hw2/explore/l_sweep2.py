"""Replays match_details' decision on the Spark pair features, for threshold/weight sweeps."""
import json, csv, sys
P = json.load(open("local_pairfeat.json", encoding="utf-8"))
lab = {r["property_id"]: r["hotel_id"] for r in csv.DictReader(open("../q2_labeled.csv", encoding="utf-8"))}
lst = [r["property_id"] for r in csv.DictReader(open("../q2_listings.csv", encoding="utf-8"))]
by = {}
for r in P:
    if not r["num_conflict"] and not r["missing_unit"] and not r["is_room"] and r["n_rooms"] <= 2: by.setdefault(r["property_id"], []).append(r)
def score(r, W=(0.4,0.3,0.3,0.15,0.10,0.10)):
    c,j,t,g,m,d = W
    return c*r["name_cont"]+j*r["name_jac"]+t*r["name_tri"]+g*r["guests_match"]-m*(r["n_rooms"]==2)-d*r["dist_m"]/250
def decide(p, T=0.75, M=0.10, W=None):
    cs = by.get(p, [])
    if not cs: return "", None, None, None
    sc = [(score(r) if W is None else score(r,W), r) for r in cs]
    sc.sort(key=lambda x: (-x[0], -(x[1]["number_of_reviews"] if x[1]["number_of_reviews"] is not None else -1), x[1]["dist_m"], x[1]["hotel_id"]))
    s, top = sc[0]
    riv = max([x[0] for x in sc if x[1]["bkey"] != top["bkey"]], default=0.0)
    return (top["hotel_id"] if s >= T and s - riv >= M else ""), s, riv, top
def f1(T, M, W=None, ids=None):
    tp=fp=fn=0
    for p,h in lab.items():
        ph = decide(p,T,M,W)[0]
        if ph and ph==h: tp+=1
        else: fp+=bool(ph); fn+=bool(h)
    pr=tp/(tp+fp) if tp+fp else 0; rc=tp/(tp+fn) if tp+fn else 0
    return (2*pr*rc/(pr+rc) if pr+rc else 0), tp, fp, fn
if __name__ == "__main__":
    print("T     M     F1   tp fp fn  #matches/2000")
    for T in (0.6,0.65,0.7,0.75,0.8,0.85,0.9):
        for M in (0.05,0.1,0.15,0.2):
            F_,tp,fp,fn = f1(T,M); nm = sum(1 for p in lst if decide(p,T,M)[0])
            print(f"{T:.2f} {M:.2f}  {F_:.3f} {tp:2} {fp:2} {fn:2}  {nm}")
