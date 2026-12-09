# Q2 pipeline. Each "# %%" block becomes one notebook cell in "Your pipeline code".
# Expects `spark`, `airbnb_df`, `booking_df`, `q2_labeled_df` and `F` to exist (they do in the notebook).

# %% Parameters (every value is justified in the report from the exploration)
import math, unicodedata
from pyspark.sql import Window

R_MAX_M   = 250.0   # candidate radius: all labeled true pairs are <= 119 m apart
CELL_DEG  = 0.01    # grid cell (~1.1 km N-S); a 3x3 neighbourhood always covers R_MAX_M
W_CONT, W_JAC, W_TRI = 0.4, 0.3, 0.3          # name similarity mix
W_GUESTS, W_MULTI, W_DIST = 0.15, 0.10, 0.10  # bonus / penalties
SCORE_MIN = -(W_MULTI + W_DIST)               # raw floor (-0.20)
SCORE_MAX = W_CONT + W_JAC + W_TRI + W_GUESTS # raw ceiling (1.15)
# the score is rescaled linearly to [0, 1]. T: accepted pairs in the hand-checked unlabeled band
# 0.65-0.70 were right about 60% of the time, above F1/2, so accepting them raises the expected F1.
# M: the old raw margin 0.10 on the new scale.
T_ACCEPT  = 0.65
MARGIN    = 0.10 / (SCORE_MAX - SCORE_MIN)                 # = 0.074
MAX_ROOM_TYPES = 2  # 3+ room types on Booking = a hotel/complex, never one Airbnb unit
# switches for the error-analysis fixes (all on in the final pipeline; toggled only in the ablation)
FIX_TRUNC    = True     # drop the cut-off last word only at exactly 50 chars and if it is rare
FIX_CODES    = True     # glued unit codes (lv5a vs lv5b) must agree
FIX_OPERATOR = True     # strip "by <operator>" from the Booking name when it matches managed_by
CITY_KEEP    = "empty"  # keep city tokens when dropping them leaves the Booking name: "empty" | "lt2" | "never"
# glued alphanumeric unit codes extracted before digit splitting (e.g. "lv5a", "2503l", "f17")
UNIT_CODE_RE = r"^([a-z]{1,2}[0-9]+[a-z]?|[0-9]+[a-z])$"
QTY_CODE_RE  = r"^([0-9]+(br|bd|ba|st|nd|rd|th|m|km|p|pax|min|mins)|m2)$"
try:
    spark.conf.set("spark.databricks.execution.timeout", "300")
except Exception:
    pass
# words that turn a number into a quantity ("2 br", "4pax", "3 zimmer") rather than a unit id
QTY_WORDS = ["br", "bd", "bdr", "bed", "beds", "bedroom", "bedrooms", "bath", "baths", "bathroom",
             "bathrooms", "ba", "room", "rooms", "zimmer", "schlafzimmer", "pax", "p", "pers", "person",
             "persons", "people", "guest", "guests", "gaste", "min", "mins", "minute", "minutes", "m",
             "m2", "sqm", "km", "star", "stars", "bhk", "x", "pieces", "camere", "habitaciones"]
# single letters that sit next to a number but are not unit letters (articles, "1º" -> "1 o")
NOT_UNIT_LETTERS = ["a", "e", "i", "o", "y", "x", "p", "m"]

# %% Text normalisation with built-in functions only
# Accent folding table for Latin letters (e.g. é->e, ö->o), built once from unicodedata.
_src, _dst = [], []
for cp in range(0xC0, 0x250):
    ch = chr(cp)
    base = unicodedata.normalize("NFKD", ch).encode("ascii", "ignore").decode()
    if base and ch.lower() == ch:
        _src.append(ch); _dst.append(base[0].lower())
for ch, base in {"ł": "l", "đ": "d", "ø": "o", "æ": "a", "œ": "o", "ß": "s", "ı": "i", "ð": "d", "þ": "t"}.items():
    if ch not in _src:
        _src.append(ch); _dst.append(base)
ACC_FROM, ACC_TO = "".join(_src), "".join(_dst)

def _clean_text(c, split_digits=True):
    """lower-case, fold accents, drop Booking's '(updated prices 2025)' and Airbnb partner
    codes like '(294204)', optionally split digits from letters (whg5 -> whg 5), keep [a-z0-9]."""
    c = F.translate(F.lower(c), ACC_FROM, ACC_TO)
    c = F.regexp_replace(c, r"\(updated prices \d{4}\)", " ")
    c = F.regexp_replace(c, r"\(\d{4,}\)", " ")
    if split_digits:
        c = F.regexp_replace(c, r"(\d+)", " $1 ")
    c = F.regexp_replace(c, r"[^a-z0-9]+", " ")
    return F.trim(c)

def norm_text(c):
    return _clean_text(c, split_digits=True)

def tokens(c):
    return F.filter(F.split(c, " "), lambda t: t != "")

def unit_codes(c):
    """Alphanumeric unit codes extracted before digit splitting (e.g. lv5a vs lv5b, 2503l)."""
    toks = tokens(_clean_text(c, split_digits=False))
    return F.array_distinct(F.filter(toks, lambda t: t.rlike(UNIT_CODE_RE) & ~t.rlike(QTY_CODE_RE)))

HAVERSINE_M = """2 * 6371000 * asin(sqrt(
    pow(sin(radians(blat - alat) / 2), 2) +
    cos(radians(alat)) * cos(radians(blat)) * pow(sin(radians(blon - alon) / 2), 2)))"""


# %% Booking side: coordinates, a usable name, guest capacities, number of room types
# The name comes from `title`; when it is null (about a third of nearby rows) we fall back
# to the URL slug (/hotel/de/oasis-08.html -> "oasis 08"), dropping trailing digits glued
# to the slug. Trailing "by <operator>" is stripped when its tokens overlap `managed_by`.
def build_booking_prep():
    base = F.coalesce(
        F.col("title"),
        F.regexp_replace(F.regexp_replace(
            F.regexp_extract("url", r"/hotel/[a-z]{2}/([^./?]+)", 1), r"(?<=[a-z])\d+$", ""), "-", " "))
    b = (booking_df
        .select(
            "hotel_id", "number_of_reviews", "managed_by",
            F.col("coordinates.lan").cast("double").alias("blat"),   # "lan" is the latitude field
            F.col("coordinates.lon").cast("double").alias("blon"),
            base.alias("_bname_base"),
            F.col("city").alias("bcity"),
            F.expr("transform(availability, x -> coalesce(x.max_number_of_guests, "
                   "cast(x.`max_number_of guests` as bigint)))").alias("bguests"),
            F.coalesce(F.size("availability"), F.lit(0)).alias("n_rooms"))
        .filter("blat is not null and blon is not null")
        .withColumn("_op_prefix", F.regexp_extract("_bname_base", r"(?i)^(.+)\s+by\s+(.+)$", 1))
        .withColumn("_op_suffix", F.regexp_extract("_bname_base", r"(?i)^(.+)\s+by\s+(.+)$", 2)))
    strip = ((F.col("_op_suffix") != "") & F.col("managed_by").isNotNull()
             & (F.size(F.array_intersect(tokens(norm_text("_op_suffix")), tokens(norm_text("managed_by")))) > 0))
    if not FIX_OPERATOR:
        strip = F.lit(False)
    return (b.withColumn("bname_raw", F.when(strip, F.col("_op_prefix")).otherwise(F.col("_bname_base")))
             .drop("_bname_base", "_op_prefix", "_op_suffix", "managed_by")
             .withColumn("btok", tokens(norm_text("bname_raw")))
             .withColumn("bcodes", unit_codes("bname_raw"))
             .withColumn("bcity_tok", tokens(norm_text("bcity"))))

booking_prep = build_booking_prep()

# Inverse document frequency of each name token over all Booking names: words like
# "apartment" or "beach" are common and say little; rare words identify a property.
_n_booking = booking_prep.count()
idf_df = (booking_prep
    .select(F.explode(F.array_distinct("btok")).alias("tok"))
    .groupBy("tok").count()
    .select("tok", F.log((F.lit(_n_booking) + 1) / (F.col("count") + 1)).alias("idf")))
IDF_UNSEEN = float(math.log(_n_booking + 1))           # token never seen on Booking
IDF_RARE   = float(math.log((_n_booking + 1) / 3))     # df <= 2: rare enough to be a cut-off fragment

def with_idf_map(df, tok_col, out_col, key):
    """Attach a map token -> idf for the tokens in tok_col."""
    m = (df.select(key, F.explode(F.array_distinct(tok_col)).alias("tok"))
           .join(idf_df, "tok", "left")
           .groupBy(key)
           .agg(F.map_from_entries(F.collect_list(
               F.struct("tok", F.coalesce("idf", F.lit(IDF_UNSEEN))))).alias(out_col)))
    return df.join(m, key, "left").withColumn(
        out_col, F.coalesce(out_col, F.create_map().cast("map<string,double>")))

# %% Airbnb side: one row per listing, parsed fields
ROOM_RE = r"(?i)^(private room|room|shared room|privatzimmer|gemeinsames zimmer|zimmer|hotelzimmer)\b"

def prep_airbnb(listings_df):
    ids = listings_df.select("property_id").distinct()
    a = (airbnb_df.join(F.broadcast(ids), "property_id")
         .withColumn("alat", F.col("lat").cast("double"))
         .withColumn("alon", F.col("long").cast("double")))
    # duplicates are the same listing scraped from different Airbnb domains: keep one row,
    # preferring rows with coordinates and a title, then the smallest URL (deterministic)
    w = Window.partitionBy("property_id").orderBy(
        F.col("alat").isNull(), F.col("listing_title").isNull(), F.col("url"))
    a = (a.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
          .withColumn("_atok_raw", tokens(norm_text("listing_title")))
          .withColumn("_last_tok", F.when(F.size("_atok_raw") > 0, F.try_element_at("_atok_raw", F.size("_atok_raw")))))
    a = a.join(idf_df.select(F.col("tok").alias("_last_tok"), F.col("idf").alias("_last_idf")), "_last_tok", "left")
    if FIX_TRUNC:
        # Airbnb cuts long titles at 50 chars: drop the last word only when the title is exactly 50
        # characters, the word is not a number, and it is a 1-char fragment or rare/unseen on Booking
        drop_last = ((F.length("listing_title") == 50) & (F.size("_atok_raw") > 1)
                     & ~F.coalesce(F.col("_last_tok"), F.lit("")).rlike("^[0-9]+$")
                     & ((F.length(F.col("_last_tok")) == 1)
                        | (F.coalesce(F.col("_last_idf"), F.lit(IDF_UNSEEN)) >= IDF_RARE)))
    else:
        drop_last = (F.length("listing_title") >= 49) & (F.size("_atok_raw") > 1)
    return a.select(
        "property_id", "alat", "alon",
        F.col("listing_title").alias("atitle"),
        F.col("guests").cast("int").alias("aguests"),
        # whole place vs. a room: description_items[0] is e.g. "Entire condo" / "Private room in home"
        F.coalesce(F.from_json("description_items", "array<string>")[0].rlike(ROOM_RE), F.lit(False)).alias("is_room"),
        F.when(drop_last, F.slice("_atok_raw", 1, F.size("_atok_raw") - 1)).otherwise(F.col("_atok_raw")).alias("atok"),
        unit_codes("listing_title").alias("acodes"))

# %% Candidate generation: grid blocking, then exact distance
def candidates(a):
    off = spark.createDataFrame([(i, j) for i in (-1, 0, 1) for j in (-1, 0, 1)], "dy int, dx int")
    a_cells = (a.filter("alat is not null and alon is not null").crossJoin(off)
               .withColumn("cy", F.floor(F.col("alat") / CELL_DEG) + F.col("dy"))
               .withColumn("cx", F.floor(F.col("alon") / CELL_DEG) + F.col("dx"))
               .drop("dy", "dx"))
    b_cells = (booking_prep
               .withColumn("cy", F.floor(F.col("blat") / CELL_DEG))
               .withColumn("cx", F.floor(F.col("blon") / CELL_DEG)))
    return (a_cells.join(b_cells, ["cy", "cx"])
            .withColumn("dist_m", F.expr(HAVERSINE_M))
            .filter(F.col("dist_m") <= R_MAX_M)
            .drop("cy", "cx"))

# %% Pair features
def jaccard(x, y):
    u = F.size(F.array_union(x, y))
    return F.when(u > 0, F.size(F.array_intersect(x, y)) / u).otherwise(F.lit(0.0))

def trigrams(tok_col):
    """Set of character 3-grams of the joined tokens (tolerates typos and glued words)."""
    s = F.concat(F.lit(" "), F.array_join(tok_col, " "), F.lit(" "))
    return F.array_distinct(F.transform(F.sequence(F.lit(1), F.greatest(F.length(s) - 2, F.lit(1))),
                                        lambda i: F.substring(s, i, 3)))

def wsum(m, keys):
    """Sum of idf weights (from map m) over the given tokens."""
    return F.aggregate(keys, F.lit(0.0), lambda acc, k: acc + F.coalesce(F.element_at(m, k), F.lit(0.0)))

def pair_features(listings_df, **_ignored):
    a = with_idf_map(prep_airbnb(listings_df), "atok", "ma", "property_id")
    c = candidates(a)
    bmap = with_idf_map(c.select("hotel_id", "btok").dropDuplicates(["hotel_id"]), "btok", "mb", "hotel_id")
    c = c.join(bmap.select("hotel_id", "mb"), "hotel_id")
    # the city name says nothing about which property it is: drop its tokens on both sides,
    # unless that would leave the Booking name empty (a name that is only the city)
    tb_nc = F.array_distinct(F.array_except("btok", "bcity_tok"))
    ta_nc = F.array_distinct(F.array_except("atok", "bcity_tok"))
    keep_city = {"empty": F.size(tb_nc) == 0, "lt2": F.size(tb_nc) < 2, "never": F.lit(False)}[CITY_KEEP]
    c = (c.withColumn("ta", F.when(keep_city, F.array_distinct("atok")).otherwise(ta_nc))
          .withColumn("tb", F.when(keep_city, F.array_distinct("btok")).otherwise(tb_nc)))
    inter = F.array_intersect("ta", "tb")
    numA = F.filter("ta", lambda t: t.rlike("^[0-9]+$"))
    numB = F.filter("tb", lambda t: t.rlike("^[0-9]+$"))
    # numbers in the Airbnb title that identify a unit (not followed by a quantity word)
    qty = F.array(*[F.lit(w) for w in QTY_WORDS])
    unitA = F.filter(F.sequence(F.lit(1), F.greatest(F.size("ta"), F.lit(1))),
                     lambda i: F.coalesce(F.try_element_at("ta", i), F.lit("")).rlike("^[0-9]+$")
                               & ~F.coalesce(F.array_contains(qty, F.try_element_at("ta", i + 1)), F.lit(False)))
    # unit letters: single letters next to a number ("F17" -> "f 17", "C-608" -> "c 608")
    def unit_letters(tok):
        return F.filter(F.sequence(F.lit(1), F.greatest(F.size(tok), F.lit(1))), lambda i:
            F.coalesce(F.try_element_at(tok, i), F.lit("")).rlike("^[a-z]$")
            & ~F.array_contains(F.array(*[F.lit(x) for x in NOT_UNIT_LETTERS]), F.coalesce(F.try_element_at(tok, i), F.lit("")))
            & (F.coalesce(F.when(i > 1, F.try_element_at(tok, F.greatest(i - 1, F.lit(1)))), F.lit("")).rlike("^[0-9]+$")
               | F.coalesce(F.try_element_at(tok, i + 1), F.lit("")).rlike("^[0-9]+$")))
    letA = F.transform(unit_letters(F.col("ta")), lambda i: F.element_at("ta", i))
    letB = F.transform(unit_letters(F.col("tb")), lambda i: F.element_at("tb", i))
    c = (c
        .withColumn("w_a", wsum(F.col("ma"), F.col("ta")))
        .withColumn("w_b", wsum(F.col("mb"), F.col("tb")))
        .withColumn("w_i", wsum(F.col("ma"), inter))
        # idf-weighted containment: the shorter name is (mostly) inside the longer one
        .withColumn("name_cont", F.when((F.col("w_a") > 0) & (F.col("w_b") > 0),
                                        F.col("w_i") / F.least("w_a", "w_b")).otherwise(F.lit(0.0)))
        # idf-weighted Jaccard: penalises extra distinctive words on either side
        .withColumn("name_jac", F.when(F.col("w_a") + F.col("w_b") - F.col("w_i") > 0,
                                       F.col("w_i") / (F.col("w_a") + F.col("w_b") - F.col("w_i"))).otherwise(F.lit(0.0)))
        .withColumn("name_tri", jaccard(trigrams(F.col("ta")), trigrams(F.col("tb"))))
        # unit numbers, unit letters and (FIX_CODES) glued unit codes must agree:
        # "Ocean Club 206" is not "Ocean Club 406", "F17" is not "D17", "LV5A" is not "LV5B"
        .withColumn("num_conflict", ((F.size(numA) > 0) & (F.size(numB) > 0)
                    & (F.size(F.array_except(numA, numB)) > 0) & (F.size(F.array_except(numB, numA)) > 0))
                    | ((F.size(letA) > 0) & (F.size(letB) > 0) & (F.size(F.array_intersect(letA, letB)) == 0))
                    | (F.lit(FIX_CODES) & (F.size("acodes") > 0) & (F.size("bcodes") > 0)
                       & (F.size(F.array_intersect("acodes", "bcodes")) == 0)))
        # Airbnb names a unit ("Ocean Club 206") but the Booking name has no number at all
        .withColumn("missing_unit", (F.size(unitA) > 0) & (F.size(numB) == 0))
        .withColumn("guests_match", F.coalesce(F.array_contains("bguests", F.col("aguests")), F.lit(False)))
        .withColumn("multi_room", F.col("n_rooms") == 2)
        .withColumn("bkey", F.array_join(F.array_sort("tb"), " ")))
    return c

# %% Score and decision
def score_col():
    """Hand-set score, rescaled linearly from [-0.20, 1.15] to [0, 1]."""
    name = W_CONT * F.col("name_cont") + W_JAC * F.col("name_jac") + W_TRI * F.col("name_tri")
    raw = (name + W_GUESTS * F.col("guests_match").cast("double")
           - W_MULTI * F.col("multi_room").cast("double")
           - W_DIST * F.col("dist_m") / R_MAX_M)
    return (raw - SCORE_MIN) / (SCORE_MAX - SCORE_MIN)

def match_details(listings_df):
    p = (pair_features(listings_df)
         .filter(~F.col("num_conflict") & ~F.col("missing_unit") & ~F.col("is_room")   # hard rules
                 & (F.col("n_rooms") <= MAX_ROOM_TYPES))
         .withColumn("score", score_col()))
    # best candidate; among same-named duplicates prefer the most reviewed, then the closest
    w = Window.partitionBy("property_id").orderBy(
        F.desc("score"), F.desc_nulls_last("number_of_reviews"), "dist_m", "hotel_id")
    # rival = best candidate with a different (city-free) name; same-named rows are duplicates
    p = (p.withColumn("rk", F.row_number().over(w))
          .withColumn("_top_key", F.first("bkey").over(w))
          .withColumn("rival_score", F.coalesce(
              F.max(F.when(F.col("bkey") != F.col("_top_key"), F.col("score"))).over(Window.partitionBy("property_id")),
              F.lit(0.0))))
    d = p.filter("rk = 1").withColumn(
        "accept", (F.col("score") >= T_ACCEPT) & (F.col("score") - F.col("rival_score") >= MARGIN))
    return (listings_df.select("property_id").join(d, "property_id", "left")
            .select("property_id", F.col("hotel_id").alias("best_hotel_id"), "score", "rival_score",
                    F.coalesce("accept", F.lit(False)).alias("accept"),
                    "atitle", "bname_raw", "dist_m", "aguests", "bguests", "n_rooms",
                    "name_cont", "name_jac", "name_tri"))
