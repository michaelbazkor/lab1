import csv, json
from common import *
lab = list(csv.DictReader(open("../q2_labeled.csv", encoding="utf-8")))
lst = [r["property_id"] for r in csv.DictReader(open("../q2_listings.csv", encoding="utf-8"))]
lab_ids = [r["property_id"] for r in lab]; hids = [r["hotel_id"] for r in lab if r["hotel_id"]]
a_rows = [r.asDict() for r in airbnb_df.filter(F.col("property_id").isin(lab_ids + lst)).collect()]
b_rows = [r.asDict(recursive=True) for r in booking_df.filter(F.col("hotel_id").isin(hids)).collect()]
json.dump(a_rows, open("local_airbnb_ours.json","w",encoding="utf-8"), ensure_ascii=False, default=str)
json.dump(b_rows, open("local_booking_lab.json","w",encoding="utf-8"), ensure_ascii=False, default=str)
from collections import Counter
ca = Counter(r["property_id"] for r in a_rows); cb = Counter(r["hotel_id"] for r in b_rows)
print("airbnb rows for our 2060 ids:", len(a_rows), "distinct:", len(ca), "missing:", len(set(lab_ids+lst)-set(ca)), "dup-count hist:", Counter(ca.values()))
print("booking rows for 30 hids:", len(b_rows), "distinct:", len(cb), "dup hist:", Counter(cb.values()))
print("booking distinct hotel_id:", booking_df.select("hotel_id").distinct().count())
print("airbnb distinct property_id:", airbnb_df.select("property_id").distinct().count())
