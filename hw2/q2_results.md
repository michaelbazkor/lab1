# Q2 final results (for the report)

Final pipeline: hand-set score rescaled to [0, 1], error-analysis fixes 1-3 (+ a narrower fix 4),
T = 0.65, M = 0.074. Run on Databricks serverless on 2026-12-09; `q2_matches.csv` here is that run's file.

## Headline numbers

| | value |
|---|---|
| labeled sample (60 listings, 30 matched) | precision 0.875, recall 0.933, **F1 0.903** (TP 28, FP 4, FN 2) |
| unlabeled set | **393 of 2,000 matched** |
| candidate pairs (R = 250 m) | 148,267 of 6,472,598,000 (reduction ratio 0.999977); 131 listings with none |

Score: S = (S_raw + 0.20) / 1.35, where
S_raw = 0.4 cont + 0.3 jac + 0.3 tri + 0.15 g - 0.10 m - 0.10 d/R (raw range [-0.20, 1.15]).
The rescaling is linear, so it changes no ranking; old raw T = 0.75 is 0.704 on the new scale.

Why each unlabeled listing was / was not matched: no candidate within 250 m 131; room (R1) 183;
every candidate fails R2-R5 222; best score < T 1,032; rival within M 39; **matched 393**.

Labeled F1 over T x M (rows T, columns M):

| T \ M | 0.000 | 0.025 | 0.050 | 0.074 | 0.100 | 0.150 |
|---|---|---|---|---|---|---|
| 0.550 | 0.879 | 0.906 | 0.906 | 0.906 | 0.906 | 0.889 |
| 0.600 | 0.892 | 0.921 | 0.921 | 0.921 | 0.921 | 0.903 |
| 0.625 | 0.875 | 0.903 | 0.903 | 0.903 | 0.903 | 0.885 |
| **0.650** | 0.875 | 0.903 | 0.903 | **0.903** | 0.903 | 0.885 |
| 0.675 | 0.903 | 0.918 | 0.918 | 0.918 | 0.918 | 0.900 |
| 0.700 | 0.915 | 0.915 | 0.915 | 0.915 | 0.915 | 0.897 |
| 0.750 | 0.912 | 0.912 | 0.912 | 0.912 | 0.912 | 0.893 |
| 0.800 | 0.852 | 0.852 | 0.852 | 0.852 | 0.852 | 0.830 |

## How T = 0.65 was chosen (without fitting the 60 labels)

The labeled F1 is flat (0.90-0.92) for T in [0.60, 0.75], so the labels cannot choose T.
We hand-checked the unlabeled decisions in the band 0.65 <= S < 0.704 (about 50 listings):
roughly 29 look correct, 17 wrong (generic names such as "Beachfront", sibling units such as
"The Oak" vs "The Cedar" or unit 1003 vs 1505, a resort instead of a unit), 6 unclear.
Accepting a group of matches raises F1 when its precision is above F1/2 (about 0.45 here);
about 60% is above that, so these matches are worth accepting.

## Versions compared (same data, same run setup)

| version | labeled F1 | unlabeled matches |
|---|---|---|
| baseline (main, T_raw = 0.75) | 0.915 | 347 |
| fixes 1-4 + rescaled score, T = 0.704 | 0.915 | 347 (23 decisions differ) |
| **final: same with T = 0.65** | **0.903** | **393** |
| MLlib LR + description similarity (hw2-q2-fuzzy-mllib) | 0.935 (in-sample) | 399 (380 shared with final) |

The LR learned weights close to the hand-set ones (cont 1.07, jac 1.08, tri 1.04, guests 0.67,
proximity 0.47; description 0.28; bedroom conflict -0.06 and multi-room -0.04 near zero), so its
extra matches come mainly from a lower effective threshold. We kept the hand-set score, which can
be written as one equation, and use the LR only as a check that the hand weights are reasonable.

Effect of each fix alone on the unlabeled set (none changes a labeled decision):
- operator stripping ("X by East West" when it matches `managed_by`): 5 gains (Kiva 228,
  Big Horn Lodge 206, Lone Palm Retreat, Estero Beach & Tennis 1201A, Plantation Tropicale),
  1 loss (Bright Home - The House Of Travelers: the operator name is in the Airbnb title too);
- glued unit codes (lv5a vs lv5b): KOZI Square LV5A now accepted, its twin LV5B is excluded;
- truncation only at exactly 50 characters and only for a rare last word: about neutral
  (fixes W South Beach 401, previously matched to unit 814; loses a few near-threshold pairs);
- keep the city tokens when removing them would leave the Booking name empty: no change.

Dropped from hw2-q2-fuzzy-mllib: MLlib LR, fuzzy description TF-IDF (descriptions are shared
by sibling units of the same operator), bedroom conflict (disagrees in 3 of ~15 checkable true
pairs), and keeping the city when fewer than 2 tokens remain (built for one case).

## Error analysis: labeled cases the final matcher gets wrong (6)

| listing | error | Airbnb / Booking | S (rival) | note |
|---|---|---|---|---|
| 1262110098198429389 | missed | Pleasant and fully equipped studio in Montreuil - II / Studio agréable et tout équipé à Montreuil - II | best is another listing, 0.394 (0.387) | French vs English title; the "ii" is now kept (title is 52 chars, the truncation rule only fires at exactly 50) |
| 555644034833092566 | missed | Happy Lloret. Touch the sea with your hand. / Happy LLoret | 0.618 (0.259) | city token removed, Booking name becomes "happy": low jac / tri |
| 32323946 | invented | Luxury Apartments Rova - Dana Apartment / Rova Apartment | 0.746 (0.391) | "Rova" is the complex, unit "Dana" is not on Booking |
| 52979132 | invented | Oasis 08 / oasis 08 (URL slug) | 0.999 (0.430) | suspected label error (`explore/l_oasis.py`) |
| 17385879 | invented (new) | Ocean Club 206 / Ocean Club Villas D206 | 0.694 (0) | unit letter only on the Booking side, so R3 cannot fire; guests 6 vs 4 |
| 970788353709375898 | invented (new) | Mulberry Cottage / Mulberry | 0.667 (0.478) | 137 m, guests 6 vs 4 |

No longer errors: East Zion Glamping Tent #9 (now 0.694, accepted).
Both new errors are admitted by the lower T and both have a guest mismatch: requiring a guest
match only in the band 0.65-0.70 would remove them (not done: it would fit these two cases).

Unlabeled near-misses named in the old notes: Kiva 228 and KOZI Square LV5A are now matched;
Brunswick Plantation 2503L is matched (0.68); Flexhome M2b correctly gets no match (M8 excluded).

All earlier report numbers that are on the raw scale (error table, sensitivity table, notes)
must be restated on [0, 1].
