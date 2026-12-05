from l_sweep import *
import random
T, M = 0.75, 0.1
def show(p, tag=""):
    fs = [f for f in cache[p] if not f["numc"] and not f["room"]]
    for f in fs: f["s"] = total(f)
    fs.sort(key=lambda f: (-f["s"], f["dist"], f["hid"]))
    a = A[p]
    print(f"{tag} {p}  A={a['listing_title']!r} g={a['guests']} room={feats(a, by[p][0])['room'] if by.get(p) else '?'}")
    for f in fs[:2]: print(f"      s={f['s']:.2f} cont={f['cont']:.2f} jac={f['jac']:.2f} tri={f['tri']:.2f} g={int(f['gm'])} nav={f['navail']} d={f['dist']:.0f} {f['bname'][:60]!r}")
print("=== labeled errors")
for p,h in lab.items():
    ph = decide(p,T,M)[0]
    if ph != h: show(p, f"[{'FP' if ph and not h else 'FN' if h and not ph else 'WRONG'}]")
print("\n=== unlabeled accepted, score in [0.75, 1.0) -- random 25")
acc = [(p, decide(p,T,M)) for p in lst]
band = [p for p,(h,s,sec) in acc if h and s < 1.0]
random.seed(0)
print("accepted total:", sum(1 for p,(h,s,sec) in acc if h), " in band:", len(band))
for p in random.sample(band, 25): show(p, "[acc]")
