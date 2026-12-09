# Q2 diagnostics for the report. Each "# %%" block becomes one notebook cell, placed after
# the match() cell. Needs the pipeline cells, q2_listings_df and q2_labeled_df.

# %% Candidate generation: does the radius keep the true pairs, and how much does it prune?
lab_pairs = q2_labeled_df.filter(F.col("hotel_id") != "")
true_dist = (prep_airbnb(lab_pairs).join(lab_pairs, "property_id")
             .join(booking_prep.select("hotel_id", "blat", "blon"), "hotel_id")
             .withColumn("dist_m", F.expr(HAVERSINE_M)))
display(true_dist.agg(F.count("*").alias("labeled_true_pairs"),
                      F.round(F.max("dist_m"), 1).alias("max_dist_m"),
                      F.round(F.expr("percentile(dist_m, 0.5)"), 1).alias("median_dist_m"),
                      F.sum((F.col("dist_m") <= R_MAX_M).cast("int")).alias(f"kept_within_{int(R_MAX_M)}m")))

cand_counts = (candidates(prep_airbnb(q2_listings_df)).groupBy("property_id").count()
               .join(q2_listings_df.select("property_id"), "property_id", "right")
               .fillna(0, ["count"]))
n_list, n_book = q2_listings_df.count(), booking_prep.count()
display(cand_counts.agg(
    F.sum("count").alias("candidate_pairs"),
    F.lit(n_list * n_book).alias("all_pairs"),
    F.round(1 - F.sum("count") / F.lit(n_list * n_book), 6).alias("reduction_ratio"),
    F.round(F.avg("count"), 1).alias("mean_per_listing"),
    F.expr("percentile(count, 0.5)").alias("median_per_listing"),
    F.max("count").alias("max_per_listing"),
    F.sum((F.col("count") == 0).cast("int")).alias("listings_without_candidates")))

# %% Why each unlabeled listing was or was not matched
def decision_reasons(listings_df):
    pf = (pair_features(listings_df)
          .withColumn("passes_rules", ~F.col("num_conflict") & ~F.col("missing_unit")
                      & (F.col("n_rooms") <= MAX_ROOM_TYPES))
          .groupBy("property_id")
          .agg(F.count("*").alias("n_cand"), F.max("is_room").alias("is_room"),
               F.sum(F.col("passes_rules").cast("int")).alias("n_pass")))
    d = match_details(listings_df).join(pf, "property_id", "left")
    return d.withColumn("reason",
        F.when(F.col("n_cand").isNull(), "1 no Booking property within radius")
         .when(F.col("is_room"), "2 Airbnb listing is a room, not a whole unit")
         .when(F.col("n_pass") == 0, "3 every candidate fails a hard rule")
         .when(F.col("score") < T_ACCEPT, "4 best score below threshold")
         .when(~F.col("accept"), "5 ambiguous: rival within margin")
         .otherwise("6 matched"))

reasons_df = decision_reasons(q2_listings_df)
display(reasons_df.groupBy("reason").count().orderBy("reason"))

# %% Sensitivity of the labeled F1 to the threshold and the margin (top and rival do not
# depend on T or M, so one pass of match_details is enough)
grid = spark.createDataFrame([(t, m) for t in (0.55, 0.60, 0.625, 0.65, 0.675, 0.70, 0.75, 0.80)
                              for m in (0.0, 0.025, 0.05, 0.074, 0.1, 0.15)], "T double, M double")
lab_det = match_details(q2_labeled_df.select("property_id")).join(q2_labeled_df, "property_id")
sens = (lab_det.crossJoin(grid)
        .withColumn("pred", F.when(F.col("best_hotel_id").isNotNull() & (F.col("score") >= F.col("T"))
                                   & (F.col("score") - F.col("rival_score") >= F.col("M")),
                                   F.col("best_hotel_id")).otherwise(F.lit("")))
        .groupBy("T", "M")
        .agg(F.sum(((F.col("pred") != "") & (F.col("pred") == F.col("hotel_id"))).cast("int")).alias("tp"),
             F.sum(((F.col("pred") != "") & (F.col("pred") != F.col("hotel_id"))).cast("int")).alias("fp"),
             F.sum(((F.col("hotel_id") != "") & (F.col("pred") != F.col("hotel_id"))).cast("int")).alias("fn"))
        .withColumn("f1", F.round(2 * F.col("tp") / (2 * F.col("tp") + F.col("fp") + F.col("fn")), 3)))
display(sens.groupBy("T").pivot("M").agg(F.first("f1")).orderBy("T"))

# %% Distribution of the best candidate's score on the unlabeled set (binned in Spark)
import matplotlib.pyplot as plt
BIN = 0.05
hist = (reasons_df.filter(F.col("score").isNotNull())
        .withColumn("bin", F.floor(F.col("score") / BIN) * BIN)
        .groupBy("bin").agg(F.sum(F.col("accept").cast("int")).alias("matched"),
                            F.sum((~F.col("accept")).cast("int")).alias("not_matched"))
        .orderBy("bin").toPandas())
fig, ax = plt.subplots(figsize=(8, 3.5))
ax.bar(hist["bin"], hist["not_matched"], width=BIN, align="edge", color="#b0b0b0", label="not matched")
ax.bar(hist["bin"], hist["matched"], width=BIN, align="edge", bottom=hist["not_matched"], color="#2a6fbb", label="matched")
ax.axvline(T_ACCEPT, color="black", ls="--", lw=1, label=f"threshold {T_ACCEPT}")
ax.set_xlim(0, 1)
ax.set_xlabel("score of the best candidate, rescaled to [0, 1] (after hard rules)"); ax.set_ylabel("listings")
ax.set_title("Unlabeled listings: best-candidate score"); ax.legend(frameon=False)
plt.tight_layout(); plt.show()

# %% Least-sure decisions on the unlabeled set, for the error analysis
# distance to the decision boundary. Accepted: how much the score could drop before either
# condition fails. Rejected: how much it would have to rise before both conditions hold.
gap_t = F.col("score") - T_ACCEPT
gap_m = F.col("score") - F.col("rival_score") - MARGIN
boundary = F.when(F.col("accept"), F.least(gap_t, gap_m)).otherwise(F.greatest(-gap_t, -gap_m))
unsure = (reasons_df.filter(F.col("score").isNotNull() & (F.col("n_pass") > 0) & ~F.col("is_room"))
          .withColumn("boundary_dist", F.round(boundary, 3))
          .select("property_id", "accept", "boundary_dist", F.round("score", 3).alias("score"),
                  F.round("rival_score", 3).alias("rival"), "atitle", "bname_raw", "best_hotel_id",
                  F.round("dist_m").alias("dist_m"), "aguests", "bguests", "n_rooms"))
display(unsure.filter("accept").orderBy("boundary_dist", "property_id").limit(15))
display(unsure.filter("not accept").orderBy("boundary_dist", "property_id").limit(15))
