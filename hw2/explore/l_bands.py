from l_sweep2 import *
import random
def line(p, tag):
    h, s, riv, top = decide(p)
    if top is None: print(f"{tag} {p}: no candidates"); return
    print(f"{tag} {p} s={s:.2f} riv={riv:.2f} d={top['dist_m']:.0f} g={top['aguests']}/{top['bguests']} nr={top['n_rooms']} c/j/t={top['name_cont']:.2f}/{top['name_jac']:.2f}/{top['name_tri']:.2f}\n      A={top['atitle']!r}\n      B={top['bname_raw']!r}")
print("=== labeled errors at T=0.75 M=0.10")
for p,h in lab.items():
    ph = decide(p)[0]
    if ph != h: line(p, "[FP]" if ph and not h else "[FN]" if h and not ph else "[WRONG]")
random.seed(1)
sc = {p: decide(p) for p in lst}
for lo, hi in ((0.65,0.75),(0.75,0.85),(0.85,1.0)):
    band = [p for p in lst if sc[p][1] is not None and lo <= sc[p][1] < hi and sc[p][1]-sc[p][2] >= 0.10]
    print(f"\n=== unlabeled, score in [{lo},{hi}), margin ok: {len(band)} listings; 8 random")
    for p in random.sample(band, 8): line(p, "  ")
