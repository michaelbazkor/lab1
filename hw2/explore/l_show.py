import json, csv, sys
A = json.load(open("local_airbnb_ours.json",encoding="utf-8")); B = {r["hotel_id"]: r for r in json.load(open("local_booking_lab.json",encoding="utf-8"))}
lab = list(csv.DictReader(open("../q2_labeled.csv", encoding="utf-8")))
i = int(sys.argv[1]); n = int(sys.argv[2]) if len(sys.argv)>2 else 300
pid, hid = lab[i]["property_id"], lab[i]["hotel_id"]
a = next(r for r in A if r["property_id"]==pid)
print("===== AIRBNB", pid)
for k,v in a.items(): print(f"[{k}] {str(v)[:n]}")
if hid:
    print("\n===== BOOKING", hid)
    for k,v in B[hid].items(): print(f"[{k}] {str(v)[:n]}")
