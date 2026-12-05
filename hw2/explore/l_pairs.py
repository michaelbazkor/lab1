import json, csv, re, math
A = json.load(open("local_airbnb_ours.json",encoding="utf-8")); B = {r["hotel_id"]: r for r in json.load(open("local_booking_lab.json",encoding="utf-8"))}
lab = list(csv.DictReader(open("../q2_labeled.csv", encoding="utf-8")))
byid = {}
for r in A: byid.setdefault(r["property_id"], []).append(r)
def hav(a1,o1,a2,o2):
    p=math.pi/180; d=0.5-math.cos((a2-a1)*p)/2+math.cos(a1*p)*math.cos(a2*p)*(1-math.cos((o2-o1)*p))/2
    return 12742000*math.asin(math.sqrt(d))
def f(x):
    try: return float(str(x).replace(",", "."))
    except: return None
for r in lab:
    pid, hid = r["property_id"], r["hotel_id"]
    rows = byid[pid]; a = rows[0]
    print(f"--- {pid}  rows={len(rows)}  -> {hid or 'NO MATCH'}")
    print(f"   A title={a['listing_title']!r} | name={a['name'][:90]!r}")
    print(f"     lat/long={a['lat']},{a['long']} guests={a['guests']} rating={a['ratings']} nrev={a['property_number_of_reviews']} details={a['details']} items={a['description_items']}")
    if len(rows)>1: print("     dup titles:", sorted({x['listing_title'] for x in rows}), "dup latlon:", sorted({(x['lat'],x['long']) for x in rows}))
    if hid:
        b = B[hid]; c = b["coordinates"] or {}
        d = hav(f(a['lat']),f(a['long']),c.get('lan'),c.get('lon')) if c.get('lan') is not None and f(a['lat']) is not None else None
        av = [(x['room_type'], x['max_number_of_guests'], x['bed_configuration']) for x in (b['availability'] or [])]
        print(f"   B title={b['title']!r} city={b['city']!r} managed_by={b['managed_by']!r}")
        print(f"     coords={c.get('lan')},{c.get('lon')}  DIST={d and round(d)}m  score={b['review_score']} nrev={b['number_of_reviews']} avail={av[:3]}")
