"""Runs the Q2 notebook section locally through Databricks Connect (display -> show, plots -> PNG)."""
import csv, time, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from common import *
_fig = [0]
def _show():
    _fig[0] += 1; plt.savefig(f"dev_fig{_fig[0]}.png", dpi=110); plt.close("all")
plt.show = _show
def display(df): df.show(30, truncate=60)
def load_q2_csv(p):
    r = list(csv.reader(open(p, encoding="utf-8")))
    return spark.createDataFrame([tuple(v.strip() for v in x) for x in r[1:]], ", ".join(f"`{c}` string" for c in r[0]))
ns = dict(spark=spark, airbnb_df=airbnb_df, booking_df=booking_df, F=F, display=display)
q2_listings_df = load_q2_csv("../q2_listings.csv"); q2_labeled_df = load_q2_csv("../q2_labeled.csv")
ns.update(q2_listings_df=q2_listings_df, q2_labeled_df=q2_labeled_df)
exec(open("../q2_pipeline.py", encoding="utf-8").read(), ns)
exec('''
def match(listings_df):
    """Return one row per listing in listings_df: property_id, hotel_id ('' = no match)."""
    return (match_details(listings_df)
            .select("property_id",
                    F.when(F.col("accept"), F.col("best_hotel_id")).otherwise(F.lit("")).alias("hotel_id")))
''', ns)
t0 = time.time()
exec(open("../q2_diagnostics.py", encoding="utf-8").read(), ns)
print(f"diagnostics: {time.time()-t0:.0f}s")
t0 = time.time()
pred = ns["match"](q2_listings_df).collect()
print(f"match(listings): {len(pred)} rows, {sum(1 for r in pred if r['hotel_id'])} matches, {time.time()-t0:.0f}s")
with open("dev_q2_matches.csv", "w", newline="", encoding="utf-8") as f:
    m = {r["property_id"]: r["hotel_id"] for r in pred}
    w = csv.writer(f); w.writerow(["property_id", "hotel_id"])
    for r in csv.DictReader(open("../q2_listings.csv", encoding="utf-8")): w.writerow([r["property_id"], m.get(r["property_id"], "")])
