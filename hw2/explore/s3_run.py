import csv, json, time
from common import *
ns = dict(spark=spark, airbnb_df=airbnb_df, booking_df=booking_df, F=F)
t0 = time.time()
exec(open("../q2_pipeline.py", encoding="utf-8").read(), ns)
print(f"pipeline defs + idf count: {time.time()-t0:.0f}s  booking rows with coords: {ns['_n_booking']:,}")
def load(p):
    r = list(csv.reader(open(p, encoding="utf-8"))); return spark.createDataFrame([tuple(x) for x in r[1:]], ", ".join(f"`{c}` string" for c in r[0]))
lab_df = load("../q2_labeled.csv"); lst_df = load("../q2_listings.csv")
both = lab_df.select("property_id").union(lst_df.select("property_id")).distinct()
t0 = time.time()
pf = ns["pair_features"](both).select("property_id","hotel_id","dist_m","name_cont","name_jac","name_tri","num_conflict","missing_unit",
        "guests_match","multi_room","is_room","bkey","number_of_reviews","bname_raw","atitle","aguests","bguests","n_rooms")
rows = [r.asDict() for r in pf.collect()]
json.dump(rows, open("local_pairfeat.json","w",encoding="utf-8"), ensure_ascii=False, default=str)
print(f"pair features: {len(rows):,} pairs in {time.time()-t0:.0f}s")
t0 = time.time()
det = ns["match_details"](lab_df.select("property_id"))
d = {r["property_id"]: r for r in det.collect()}
print(f"match_details(labeled): {time.time()-t0:.0f}s")
labels = {r["property_id"]: r["hotel_id"] for r in csv.DictReader(open("../q2_labeled.csv", encoding="utf-8"))}
tp=fp=fn=0
for p,h in labels.items():
    ph = d[p]["best_hotel_id"] if d[p]["accept"] else ""
    if ph and ph==h: tp+=1
    else: fp+=bool(ph); fn+=bool(h)
pr=tp/(tp+fp); rc=tp/(tp+fn); print(f"labeled: P={pr:.3f} R={rc:.3f} F1={2*pr*rc/(pr+rc):.3f} tp={tp} fp={fp} fn={fn}")
