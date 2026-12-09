# Q2 pipeline. Each "# %%" block becomes one notebook cell in "Your pipeline code".
# Expects `spark`, `airbnb_df`, `booking_df`, `q2_labeled_df` and `F` to exist (they do in the notebook).

# %% Parameters (every value is justified in the report from the exploration)
import math, unicodedata
from collections import Counter
from pyspark.sql import Window
from pyspark.sql.types import DoubleType, StructField, StructType
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.functions import vector_to_array

R_MAX_M   = 250.0   # candidate radius: all labeled true pairs are <= 119 m apart
CELL_DEG  = 0.01    # grid cell (~1.1 km N-S); a 3x3 neighbourhood always covers R_MAX_M
W_CONT, W_JAC, W_TRI = 0.4, 0.3, 0.3          # name similarity mix (prior / hand-tuned)
W_GUESTS, W_MULTI, W_DIST = 0.15, 0.10, 0.10  # bonus / penalties (prior / hand-tuned)
SCORE_MIN = -(W_MULTI + W_DIST)               # raw floor (-0.20)
SCORE_MAX = W_CONT + W_JAC + W_TRI + W_GUESTS # raw ceiling (1.15)
FUZZY_MIN_LEN = 5   # min token length for Damerau-Levenshtein <= 1 matching (avoids conflating short names)
FUZZY_WEIGHT  = 0.8 # discount factor for fuzzy edit-1 token matches relative to exact matches
REG_PARAM = 0.05    # L2 regularization for MLlib LogisticRegression
TOPK_NEG  = 5       # hardest negative candidates per labeled listing used for training
T_ACCEPT  = 0.45    # minimum MLlib match probability of the best candidate
MARGIN    = 0.075   # best candidate must beat the best differently-named rival by this much
MAX_ROOM_TYPES = 2  # 3+ room types on Booking = a hotel/complex, never one Airbnb unit
FEATURE_COLS = ["name_cont", "name_jac", "name_tri", "desc_fuzzy_cos",
                "guests_match_d", "multi_room_d", "prox", "bed_conflict_d"]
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

def _is_edit1(a, b):
    """True iff Damerau-Levenshtein distance(a, b) <= 1 (1 sub, insert, delete, or adjacent swap)."""
    if a == b:
        return True
    la, lb = len(a), len(b)
    if abs(la - lb) > 1:
        return False
    if la == lb:
        diffs = [i for i in range(la) if a[i] != b[i]]
        return len(diffs) == 1 or (
            len(diffs) == 2 and diffs[1] == diffs[0] + 1
            and a[diffs[0]] == b[diffs[1]] and a[diffs[1]] == b[diffs[0]])
    if la > lb:
        a, b, la, lb = b, a, lb, la
    i = j = 0
    skipped = False
    while i < la and j < lb:
        if a[i] == b[j]:
            i += 1; j += 1
        elif not skipped:
            skipped = True; j += 1
        else:
            return False
    return True

_MIN_FL = int(FUZZY_MIN_LEN)
_F_WT = float(FUZZY_WEIGHT)

def _fuzzy_tfidf_sim(toks_a, toks_b, idf_a, idf_b, default_idf):
    if not toks_a or not toks_b:
        return (0.0, 0.0)
    ca, cb = Counter(toks_a), Counter(toks_b)
    ia, ib = idf_a or {}, idf_b or {}
    wa = {t: (1.0 + math.log(k)) * ia.get(t, default_idf) for t, k in ca.items()}
    wb = {t: (1.0 + math.log(k)) * ib.get(t, default_idf) for t, k in cb.items()}
    na = math.sqrt(sum(v * v for v in wa.values()))
    nb = math.sqrt(sum(v * v for v in wb.values()))
    if na == 0.0 or nb == 0.0:
        return (0.0, 0.0)
    dot = w_inter = 0.0
    matched_b = set()
    rem_a = []
    for t, va in wa.items():
        if t in wb:
            dot += va * wb[t]
            w_inter += min(va, wb[t])
            matched_b.add(t)
        else:
            rem_a.append(t)
    rem_b = [t for t in wb if t not in matched_b and len(t) >= _MIN_FL and not t.isdigit()]
    if rem_a and rem_b:
        by_pre, by_suf = {}, {}
        for u in rem_b:
            by_pre.setdefault(u[:2], []).append(u)
            by_suf.setdefault(u[-2:], []).append(u)
        used_b = set()
        for t in sorted(rem_a, key=lambda x: -wa[x]):
            if len(t) < _MIN_FL or t.isdigit():
                continue
            cands_b = set(by_pre.get(t[:2], ())) | set(by_suf.get(t[-2:], ()))
            best_b = max(
                (u for u in cands_b if u not in used_b and abs(len(t) - len(u)) <= 1 and _is_edit1(t, u)),
                key=lambda u: wb[u], default=None)
            if best_b is not None:
                used_b.add(best_b)
                dot += _F_WT * wa[t] * wb[best_b]
                w_inter += _F_WT * min(wa[t], wb[best_b])
    cos = min(1.0, dot / (na * nb))
    sum_min = min(sum(wa.values()), sum(wb.values()))
    cont = min(1.0, w_inter / sum_min) if sum_min > 0.0 else 0.0
    return (float(cos), float(cont))

fuzzy_tfidf_udf = F.udf(_fuzzy_tfidf_sim, StructType([
    StructField("cos", DoubleType()),
    StructField("cont", DoubleType()),
]))

def _desc_fuzzy_cos(toks_a, toks_b):
    return _fuzzy_tfidf_sim(toks_a, toks_b, IDF_DESC_MAP, IDF_DESC_MAP, IDF_DESC_UNSEEN)[0]

desc_fuzzy_udf = F.udf(_desc_fuzzy_cos, DoubleType())

HAVERSINE_M = """2 * 6371000 * asin(sqrt(
    pow(sin(radians(blat - alat) / 2), 2) +
    cos(radians(alat)) * cos(radians(blat)) * pow(sin(radians(blon - alon) / 2), 2)))"""

# %% Booking side: coordinates, a usable name, guest capacities, room types, descriptions
# The name comes from `title`; when it is null (about a third of nearby rows) we fall back
# to the URL slug (/hotel/de/oasis-08.html -> "oasis 08"), dropping trailing digits glued
# to the slug. Trailing "by <operator>" is stripped when its tokens overlap `managed_by`.
_bname_base = F.coalesce(
    F.col("title"),
    F.regexp_replace(F.regexp_replace(
        F.regexp_extract("url", r"/hotel/[a-z]{2}/([^./?]+)", 1), r"(?<=[a-z])\d+$", ""), "-", " ")
)
_bbeds_expr = r"""array_distinct(filter(transform(availability, x ->
    CASE
        WHEN lower(coalesce(x.room_type, '')) rlike 'studio' THEN 0
        WHEN lower(coalesce(x.room_type, '')) rlike '\\b(1|one)[- ]+bedroom' THEN 1
        WHEN lower(coalesce(x.room_type, '')) rlike '\\b(2|two)[- ]+bedroom' THEN 2
        WHEN lower(coalesce(x.room_type, '')) rlike '\\b(3|three)[- ]+bedroom' THEN 3
        WHEN lower(coalesce(x.room_type, '')) rlike '\\b(4|four)[- ]+bedroom' THEN 4
        WHEN lower(coalesce(x.room_type, '')) rlike '\\b(5|five)[- ]+bedroom' THEN 5
        WHEN lower(coalesce(x.room_type, '')) rlike '\\b(6|six)[- ]+bedroom' THEN 6
        WHEN lower(coalesce(x.room_type, '')) rlike '\\b(7|seven)[- ]+bedroom' THEN 7
        WHEN lower(coalesce(x.room_type, '')) rlike '\\b(8|eight)[- ]+bedroom' THEN 8
        ELSE NULL
    END), v -> v IS NOT NULL))"""

booking_prep = (booking_df
    .select(
        "hotel_id", "number_of_reviews", "managed_by",
        F.col("coordinates.lan").cast("double").alias("blat"),   # "lan" is the latitude field
        F.col("coordinates.lon").cast("double").alias("blon"),
        _bname_base.alias("_bname_base"),
        F.col("city").alias("bcity"),
        F.expr("transform(availability, x -> coalesce(x.max_number_of_guests, "
               "cast(x.`max_number_of guests` as bigint)))").alias("bguests"),
        F.coalesce(F.size("availability"), F.lit(0)).alias("n_rooms"),
        F.expr(_bbeds_expr).alias("bbeds"))
    .filter("blat is not null and blon is not null")
    .withColumn("_op_prefix", F.regexp_extract("_bname_base", r"(?i)^(.+)\s+by\s+(.+)$", 1))
    .withColumn("_op_suffix", F.regexp_extract("_bname_base", r"(?i)^(.+)\s+by\s+(.+)$", 2))
    .withColumn("bname_raw", F.when(
        (F.col("_op_suffix") != "") & F.col("managed_by").isNotNull()
        & (F.size(F.array_intersect(tokens(norm_text("_op_suffix")), tokens(norm_text("managed_by")))) > 0),
        F.col("_op_prefix")).otherwise(F.col("_bname_base")))
    .drop("_bname_base", "_op_prefix", "_op_suffix", "managed_by")
    .withColumn("btok", tokens(norm_text("bname_raw")))
    .withColumn("bcodes", unit_codes("bname_raw"))
    .withColumn("bcity_tok", tokens(norm_text("bcity"))))

# Inverse document frequency over all Booking titles and descriptions (materialized once)
_n_booking = booking_prep.count()
idf_df = (booking_prep
    .select(F.explode(F.array_distinct("btok")).alias("tok"))
    .groupBy("tok").count()
    .select("tok", F.log((F.lit(_n_booking) + 1) / (F.col("count") + 1)).alias("idf")))
IDF_UNSEEN = float(math.log(_n_booking + 1))           # token never seen on Booking
IDF_DESC_UNSEEN = IDF_UNSEEN
IDF_RARE   = float(math.log((_n_booking + 1) / 3))     # rare/unseen threshold for truncation check
_desc_idf_rows = (booking_df
    .filter("coordinates.lan is not null and coordinates.lon is not null")
    .select(F.explode(F.array_distinct(F.filter(
        tokens(norm_text(F.concat_ws(" ", F.col("description"), F.col("property_information")))),
        lambda t: F.length(t) >= 3))).alias("tok"))
    .groupBy("tok").count()
    .filter(F.col("count") >= 20)
    .select("tok", F.log((F.lit(_n_booking) + 1) / (F.col("count") + 1)).alias("idf"))
    .collect())
IDF_DESC_MAP = {r["tok"]: float(r["idf"]) for r in _desc_idf_rows}

def with_idf_map(df, tok_col, out_col, key, ref_idf=idf_df, unseen=IDF_UNSEEN):
    """Attach a map token -> idf for the tokens in tok_col."""
    m = (df.select(key, F.explode(F.array_distinct(tok_col)).alias("tok"))
           .join(ref_idf, "tok", "left")
           .groupBy(key)
           .agg(F.map_from_entries(F.collect_list(
               F.struct("tok", F.coalesce("idf", F.lit(unseen))))).alias(out_col)))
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
    _det_l = F.lower(F.coalesce(F.col("details"), F.lit("")))
    _det_bed = F.regexp_extract(_det_l, r"(\d+)\s*bedroom", 1)
    # Airbnb cuts long titles at 50 chars: only drop final token when length == 50, non-numeric,
    # and the final token is a 1-char fragment or rare/unseen on Booking (df <= 2)
    _drop_last = (
        (F.length("listing_title") == 50) & (F.size("_atok_raw") > 1)
        & ~F.coalesce(F.col("_last_tok"), F.lit("")).rlike("^[0-9]+$")
        & ((F.length(F.col("_last_tok")) == 1) | (F.coalesce(F.col("_last_idf"), F.lit(IDF_UNSEEN)) >= IDF_RARE))
    )
    return a.select(
        "property_id", "alat", "alon",
        F.col("listing_title").alias("atitle"),
        F.col("guests").cast("int").alias("aguests"),
        F.coalesce(F.from_json("description_items", "array<string>")[0].rlike(ROOM_RE), F.lit(False)).alias("is_room"),
        F.when(_drop_last, F.slice("_atok_raw", 1, F.size("_atok_raw") - 1)).otherwise(F.col("_atok_raw")).alias("atok"),
        unit_codes("listing_title").alias("acodes"),
        F.when(_det_l.contains("studio"), F.lit(0)).when(_det_bed != "", _det_bed.cast("int")).alias("abed"),
        F.filter(tokens(norm_text("description")), lambda t: F.length(t) >= 3).alias("adesc_tok"))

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

def pair_features(listings_df, include_desc_fuzzy=True, include_title_fuzzy=False):
    a = with_idf_map(prep_airbnb(listings_df), "atok", "ma", "property_id")
    c = candidates(a)
    buniq = c.select("hotel_id", "btok").dropDuplicates(["hotel_id"])
    bmap_t = with_idf_map(buniq, "btok", "mb", "hotel_id")
    c = c.join(bmap_t.select("hotel_id", "mb"), "hotel_id")
    if include_desc_fuzzy:
        bdesc = (booking_df.join(F.broadcast(buniq.select("hotel_id")), "hotel_id")
                 .select("hotel_id", F.filter(
                     tokens(norm_text(F.concat_ws(" ", F.col("description"), F.col("property_information")))),
                     lambda t: F.length(t) >= 3).alias("bdesc_tok")))
        c = c.join(bdesc, "hotel_id")
    # drop city tokens only when Booking keeps at least 2 tokens (preserves "Happy Lloret")
    _tb_nc = F.array_distinct(F.array_except("btok", "bcity_tok"))
    _ta_nc = F.array_distinct(F.array_except("atok", "bcity_tok"))
    _keep_city = F.size(_tb_nc) < 2
    c = (c.withColumn("ta", F.when(_keep_city, F.array_distinct("atok")).otherwise(_ta_nc))
          .withColumn("tb", F.when(_keep_city, F.array_distinct("btok")).otherwise(_tb_nc)))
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
        # unit numbers, split unit letters, and pre-split alphanumeric codes must agree
        .withColumn("num_conflict", ((F.size(numA) > 0) & (F.size(numB) > 0)
                    & (F.size(F.array_except(numA, numB)) > 0) & (F.size(F.array_except(numB, numA)) > 0))
                    | ((F.size(letA) > 0) & (F.size(letB) > 0) & (F.size(F.array_intersect(letA, letB)) == 0))
                    | ((F.size("acodes") > 0) & (F.size("bcodes") > 0)
                       & (F.size(F.array_intersect("acodes", "bcodes")) == 0)))
        .withColumn("missing_unit", (F.size(unitA) > 0) & (F.size(numB) == 0))
        .withColumn("guests_match", F.coalesce(F.array_contains("bguests", F.col("aguests")), F.lit(False)))
        .withColumn("multi_room", F.col("n_rooms") == 2)
        .withColumn("bed_conflict", F.col("abed").isNotNull() & (F.size("bbeds") > 0)
                    & ~F.array_contains("bbeds", F.col("abed")))
        .withColumn("guests_match_d", F.col("guests_match").cast("double"))
        .withColumn("multi_room_d", F.col("multi_room").cast("double"))
        .withColumn("bed_conflict_d", F.col("bed_conflict").cast("double"))
        .withColumn("prox", 1.0 - F.col("dist_m") / F.lit(R_MAX_M))
        .withColumn("bkey", F.array_join(F.array_sort("tb"), " ")))
    _passes = ~F.col("num_conflict") & ~F.col("missing_unit") & ~F.col("is_room") & (F.col("n_rooms") <= MAX_ROOM_TYPES)
    if include_title_fuzzy:
        _tf = F.when(_passes, fuzzy_tfidf_udf("ta", "tb", "ma", "mb", F.lit(IDF_UNSEEN)))
        c = (c.withColumn("title_fuzzy_cos", F.coalesce(_tf["cos"], F.lit(0.0)))
              .withColumn("title_fuzzy_cont", F.coalesce(_tf["cont"], F.lit(0.0))))
    else:
        c = c.withColumn("title_fuzzy_cos", F.lit(0.0)).withColumn("title_fuzzy_cont", F.lit(0.0))
    if include_desc_fuzzy:
        _df = F.when(_passes, desc_fuzzy_udf("adesc_tok", "bdesc_tok"))
        c = c.withColumn("desc_fuzzy_cos", F.coalesce(_df, F.lit(0.0)))
    else:
        c = c.withColumn("desc_fuzzy_cos", F.lit(0.0))
    return c

# %% Score and decision
def score_prior_col():
    """Normalized [0, 1] hand-tuned prior used for hard-negative mining and CV comparison."""
    name = W_CONT * F.col("name_cont") + W_JAC * F.col("name_jac") + W_TRI * F.col("name_tri")
    raw = (name + W_GUESTS * F.col("guests_match_d") - W_MULTI * F.col("multi_room_d")
           - W_DIST * (1.0 - F.col("prox")))
    return (raw - SCORE_MIN) / (SCORE_MAX - SCORE_MIN)

def fit_lr_model(labeled_df, feat_cols=FEATURE_COLS, reg=REG_PARAM, precomputed_pf=None):
    """Fit L2-regularized MLlib LogisticRegression on labeled positives + top-K hardest negatives."""
    base = precomputed_pf if precomputed_pf is not None else (
        pair_features(labeled_df.select("property_id"))
        .filter(~F.col("num_conflict") & ~F.col("missing_unit") & ~F.col("is_room")
                & (F.col("n_rooms") <= MAX_ROOM_TYPES)))
    train_df = (base.join(labeled_df.select("property_id", F.col("hotel_id").alias("true_hid")), "property_id")
                .withColumn("label", F.when((F.col("true_hid") != "") & (F.col("hotel_id") == F.col("true_hid")),
                                            F.lit(1.0)).otherwise(F.lit(0.0)))
                .withColumn("_prior", score_prior_col()))
    w_neg = Window.partitionBy("property_id", "label").orderBy(F.desc("_prior"), "dist_m", "hotel_id")
    train_df = (train_df.withColumn("_neg_rk", F.row_number().over(w_neg))
                .filter((F.col("label") == 1.0) | (F.col("_neg_rk") <= TOPK_NEG))
                .withColumn("sw", F.when(F.col("label") == 1.0, F.lit(float(TOPK_NEG))).otherwise(F.lit(1.0)))
                .select(*feat_cols, "label", "sw"))
    if precomputed_pf is None:
        train_df = spark.createDataFrame(train_df.collect(), train_df.schema)
    assembler = VectorAssembler(inputCols=list(feat_cols), outputCol="features")
    lr = LogisticRegression(featuresCol="features", labelCol="label", weightCol="sw",
                            regParam=reg, elasticNetParam=0.0, standardization=False, maxIter=100)
    return assembler, lr.fit(assembler.transform(train_df))

lr_assembler, lr_model = fit_lr_model(q2_labeled_df)
print("MLlib LR weights:", dict(zip(FEATURE_COLS, [round(float(x), 3) for x in lr_model.coefficients])),
      "intercept:", round(float(lr_model.intercept), 3))

def match_details(listings_df):
    p = (pair_features(listings_df)
         .filter(~F.col("num_conflict") & ~F.col("missing_unit") & ~F.col("is_room")   # hard rules
                 & (F.col("n_rooms") <= MAX_ROOM_TYPES)))
    p = lr_model.transform(lr_assembler.transform(p)).withColumn("score", vector_to_array("probability")[1])
    # best candidate; among same-named duplicates prefer the most reviewed, then the closest
    w = Window.partitionBy("property_id").orderBy(
        F.desc("score"), F.desc_nulls_last("number_of_reviews"), "dist_m", "hotel_id")
    w_all = Window.partitionBy("property_id")
    p = (p.withColumn("rk", F.row_number().over(w))
          .withColumn("_top_key", F.first("bkey").over(w))
          .withColumn("rival_score", F.coalesce(
              F.max(F.when(F.col("bkey") != F.col("_top_key"), F.col("score"))).over(w_all),
              F.lit(0.0))))
    d = p.filter("rk = 1").withColumn(
        "accept", (F.col("score") >= T_ACCEPT) & (F.col("score") - F.col("rival_score") >= MARGIN))
    return (listings_df.select("property_id").join(d, "property_id", "left")
            .select("property_id", F.col("hotel_id").alias("best_hotel_id"), "score", "rival_score",
                    F.coalesce("accept", F.lit(False)).alias("accept"),
                    "atitle", "bname_raw", "dist_m", "aguests", "bguests", "n_rooms",
                    "name_cont", "name_jac", "name_tri", "desc_fuzzy_cos", "bed_conflict"))
