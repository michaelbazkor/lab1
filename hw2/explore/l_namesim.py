import json, csv, re, unicodedata
C = json.load(open("local_cands_1km.json",encoding="utf-8"))
A = {}
for r in json.load(open("local_airbnb_ours.json",encoding="utf-8")): A.setdefault(r["property_id"], r)
lab = {r["property_id"]: r["hotel_id"] for r in csv.DictReader(open("../q2_labeled.csv", encoding="utf-8"))}
def norm(s):
    s = unicodedata.normalize("NFKD", s or "").encode("ascii","ignore").decode().lower()
    s = re.sub(r"\(updated prices \d{4}\)", " ", s); s = re.sub(r"\(\d+\)", " ", s)
    return re.sub(r"[^a-z0-9]+", " ", s).strip()
def btitle(r):
    t = r["title"]
    if t:
        if r["city"]: t = re.sub(r",\s*"+re.escape(r["city"])+r"\s*\(updated prices \d{4}\)\s*$", "", t)
        return norm(t)
    m = re.search(r"/hotel/\w+/([^./]+)", r["url"] or "");  return norm(m.group(1).replace("-"," ")) if m else ""
def grams(s, n=3): s=f" {s} "; return {s[i:i+n] for i in range(len(s)-n+1)}
def sim(a,b):
    if not a or not b: return 0.0
    ga, gb = grams(a), grams(b); tri = len(ga&gb)/len(ga|gb)
    ta, tb = set(a.split()), set(b.split()); cont = len(ta&tb)/min(len(ta),len(tb))
    return round(max(tri, 0.5*tri+0.5*cont),3)
by = {}
for r in C:
    if r["property_id"] in lab and r["dist"]<=300: by.setdefault(r["property_id"], []).append(r)
for pid, hid in lab.items():
    a = A[pid]; at = norm(a["listing_title"]); g = int(a["guests"]) if (a["guests"] or "").isdigit() else None
    cs = by.get(pid, [])
    for c in cs: c["s"] = sim(at, btitle(c)); c["g"] = g in (c["bguests"] or [])
    cs.sort(key=lambda c: -c["s"])
    top = cs[:2]
    tr = next((i for i,c in enumerate(cs) if c["hotel_id"]==hid), None)
    lab_s = "MATCH" if hid else "none "
    desc = " | ".join(f"s={c['s']:.2f} d={c['dist']:.0f} g={'Y' if c['g'] else 'n'} {btitle(c)[:45]!r}" for c in top)
    print(f"{lab_s} {pid:>20} n={len(cs):4} truerank={tr} | A={at[:40]!r}\n      {desc}")
