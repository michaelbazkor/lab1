from l_proto import *
def total(f):
    name = 0.4*f["cont"] + 0.3*f["jac"] + 0.3*f["tri"]
    return name + 0.15*f["gm"] - 0.10*(f["navail"]>1) - 0.10*f["dist"]/R
def decide(pid, T, M):
    a = A[pid]
    fs = [f for f in scored(pid) if not f["numc"] and not f["room"]]
    if not fs: return "", 0, 0
    for f in fs: f["s"] = total(f)
    fs.sort(key=lambda f: (-f["s"], f["dist"], f["hid"]))
    top = fs[0]; sec = fs[1]["s"] if len(fs)>1 else 0.0
    ok = top["s"] >= T and top["s"] - sec >= M
    return (top["hid"] if ok else ""), top["s"], sec
cache = {p: scored(p) for p in list(lab)+lst}
_sc = scored
scored = lambda p: [dict(f) for f in cache[p]]
def f1(T, M):
    tp=fp=fn=0
    for p,h in lab.items():
        ph = decide(p,T,M)[0]
        if ph and ph==h: tp+=1
        else: fp += bool(ph); fn += bool(h)
    pr = tp/(tp+fp) if tp+fp else 0; rc = tp/(tp+fn) if tp+fn else 0
    return (2*pr*rc/(pr+rc) if pr+rc else 0), tp, fp, fn
print("T     M    F1   tp fp fn  #matches(unlabeled 2000)")
for T in (0.6,0.7,0.75,0.8,0.85,0.9,0.95):
    for M in (0.0,0.1,0.2):
        F,tp,fp,fn = f1(T,M)
        nm = sum(1 for p in lst if decide(p,T,M)[0])
        print(f"{T:.2f} {M:.1f}  {F:.3f} {tp:2} {fp:2} {fn:2}  {nm}")
