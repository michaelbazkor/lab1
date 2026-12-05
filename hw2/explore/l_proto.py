"""Local prototype of the Q2 matcher on the collected candidate pairs (for fast iteration)."""
import json, csv, re, math, unicodedata, sys
from collections import Counter
R = 250
C = [r for r in json.load(open("local_cands_1km.json",encoding="utf-8")) if r["dist"] <= R]
A = {}
for r in json.load(open("local_airbnb_ours.json",encoding="utf-8")): A.setdefault(r["property_id"], r)
lab = {r["property_id"]: r["hotel_id"] for r in csv.DictReader(open("../q2_labeled.csv", encoding="utf-8"))}
lst = [r["property_id"] for r in csv.DictReader(open("../q2_listings.csv", encoding="utf-8"))]

def norm(s):
    s = unicodedata.normalize("NFKD", s or "").encode("ascii","ignore").decode().lower()
    s = re.sub(r"\(updated prices \d{4}\)", " ", s)
    s = re.sub(r"\(\d{4,}\)", " ", s)                 # partner codes like (294204)
    s = re.sub(r"(\d+)", r" \1 ", s)                  # split digits from letters: whg5 -> whg 5
    return re.sub(r"[^a-z0-9]+", " ", s).strip()
def bname(r):
    t = r["title"]
    if t:
        if r["city"]: t = re.sub(r",\s*"+re.escape(r["city"])+r"\s*$", "", re.sub(r"\(updated prices \d{4}\)\s*$","",t).strip())
        return norm(t)
    m = re.search(r"/hotel/\w+/([^./?]+)", r["url"] or "")
    return norm(m.group(1).replace("-"," ")) if m else ""
def toks(s): return s.split()
# document frequency over Booking candidate names (prototype stand-in for global IDF)
bn = {r["hotel_id"]: bname(r) for r in C}
df = Counter(t for n in bn.values() for t in set(toks(n))); N = len(bn)
idf = lambda t: math.log((N+1)/(df.get(t,0)+1))
def grams(s, n=3): s=f" {s} "; return {s[i:i+n] for i in range(max(len(s)-n+1,0))}
ROOM = re.compile(r"^(private room|room|shared room|privatzimmer|gemeinsames zimmer|zimmer|hotelzimmer)\b", re.I)

def feats(a, c):
    raw = a["listing_title"] or ""
    at = toks(norm(raw))
    if len(raw) >= 49 and len(at) > 1: at = at[:-1]          # truncated title: last token unreliable
    btoks = toks(bn[c["hotel_id"]])
    city = set(toks(norm(c["city"] or "")))
    A_, B_ = set(at)-city, set(btoks)-city
    wA, wB = sum(map(idf,A_)), sum(map(idf,B_)); wI = sum(map(idf, A_&B_))
    cont = wI/min(wA,wB) if wA and wB else 0.0
    jac = wI/(wA+wB-wI) if wA+wB-wI else 0.0
    nA = {t for t in at if t.isdigit()}; nB = {t for t in btoks if t.isdigit()}
    numc = bool(nA and nB and not (nA<=nB or nB<=nA))
    ga, gb = grams(" ".join(at)), grams(" ".join(btoks))
    tri = len(ga&gb)/len(ga|gb) if ga|gb else 0.0
    try: g = int(a["guests"])
    except: g = None
    gm = g is not None and g in (c["bguests"] or [])
    try: di = json.loads(a["description_items"] or "[]")
    except: di = []
    room = bool(di and ROOM.match(di[0]))
    return dict(cont=cont, jac=jac, tri=tri, numc=numc, gm=gm, room=room, navail=len(c["brooms"] or []), dist=c["dist"], bname=bn[c["hotel_id"]])

by = {}
for c in C: by.setdefault(c["property_id"], []).append(c)
def scored(pid):
    a = A[pid]; out = []
    for c in by.get(pid, []):
        f = feats(a, c); f["hid"] = c["hotel_id"]; out.append(f)
    return out
if __name__ == "__main__":
    for pid, hid in lab.items():
        fs = sorted(scored(pid), key=lambda f: -(0.5*f["cont"]+0.5*f["jac"]))
        tr = next((i for i,f in enumerate(fs) if f["hid"]==hid), None)
        print(f"{'MATCH' if hid else 'none '} {pid:>20} rank={tr}  A={norm(A[pid]['listing_title'])[:38]!r}")
        for f in fs[:2]:
            print(f"     {'*' if f['hid']==hid else ' '} cont={f['cont']:.2f} jac={f['jac']:.2f} tri={f['tri']:.2f} num!={int(f['numc'])} g={int(f['gm'])} room={int(f['room'])} nav={f['navail']} d={f['dist']:.0f} {f['bname'][:42]!r}")
