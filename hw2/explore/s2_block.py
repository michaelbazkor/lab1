import csv, json
from common import *
from pyspark.sql import Window
ids = [r["property_id"] for r in csv.DictReader(open("../q2_labeled.csv", encoding="utf-8"))] + \
      [r["property_id"] for r in csv.DictReader(open("../q2_listings.csv", encoding="utf-8"))]
CELL = 0.01  # degrees (~1.1 km lat)
a = (airbnb_df.filter(F.col("property_id").isin(ids))
     .withColumn("alat", F.col("lat").cast("double")).withColumn("alon", F.col("long").cast("double"))
     .withColumn("rn", F.row_number().over(Window.partitionBy("property_id").orderBy(F.col("alat").isNull())))
     .filter("rn = 1").select("property_id","alat","alon"))
print("airbnb ids:", a.count(), " with null coords:", a.filter("alat is null or alon is null").count())
b = (booking_df.select("hotel_id","title","city","url","managed_by","review_score","number_of_reviews",
        F.col("coordinates.lan").alias("blat"), F.col("coordinates.lon").alias("blon"),
        F.expr("transform(availability, x -> x.max_number_of_guests)").alias("bguests"),
        F.expr("transform(availability, x -> x.room_type)").alias("brooms")))
print("booking null coords:", b.filter("blat is null or blon is null").count())
b = b.filter("blat is not null and blon is not null") \
     .withColumn("cy", F.floor(F.col("blat")/CELL)).withColumn("cx", F.floor(F.col("blon")/CELL))
off = spark.createDataFrame([(i,j) for i in (-1,0,1) for j in (-1,0,1)], "dy int, dx int")
ak = a.crossJoin(off).withColumn("cy", F.floor(F.col("alat")/CELL)+F.col("dy")).withColumn("cx", F.floor(F.col("alon")/CELL)+F.col("dx"))
p = ak.join(b, ["cy","cx"]).withColumn("dist", 2*6371000*F.asin(F.sqrt(
        F.pow(F.sin(F.radians(F.col("blat")-F.col("alat"))/2),2) +
        F.cos(F.radians("alat"))*F.cos(F.radians("blat"))*F.pow(F.sin(F.radians(F.col("blon")-F.col("alon"))/2),2))))
p = p.filter("dist <= 1000").drop("cy","cx","dy","dx")
rows = [r.asDict(recursive=True) for r in p.collect()]
json.dump(rows, open("local_cands_1km.json","w",encoding="utf-8"), ensure_ascii=False, default=str)
print("candidate pairs within 1km:", len(rows))
