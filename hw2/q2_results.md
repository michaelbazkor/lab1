# Q2 final results (`V2_IDF`, for the report)

Final pipeline: simplified 4-term convex score in `[0, 1]` (IDF-weighted containment + IDF-weighted Jaccard + guest match + proximity; trigrams and `multi_room` dropped via component ablation), error-analysis fixes 1–3, `T = 0.65`, `M = 0.08`. Run on Databricks serverless on 2026-12-15 against the updated `q2_labeled.csv` (36 matches / 24 non-matches); `q2_matches.csv` here is that run's file.

## Headline numbers

| | value |
|---|---|
| labeled sample (60 listings, 36 matched) | precision 0.909, recall 0.833, **F1 0.870** (TP 30, FP 3, FN 6) |
| unlabeled set | **418 of 2,000 matched (20.90%)** |
| candidate pairs (R = 250 m) | 148,267 of 6,472,598,000 (reduction ratio 0.999977); 131 listings with none |

Score directly in `[0, 1]`:

`S = 0.40 cont + 0.40 jac + 0.15 g + 0.05 (1 - d / R)`

with `R = 250 m`, acceptance threshold `T = 0.65`, and rival margin `M = 0.08`.

Why each unlabeled listing was / was not matched: no candidate within 250 m 131; room (R1) 183; every candidate fails R2–R5 222; best score < T 1,014; rival within M 32; **matched 418**.

Labeled F1 over `T × M` (rows `T`, columns `M`):

| `T \ M` | `0.000` | `0.025` | `0.050` | `0.080` | `0.100` | `0.150` |
|---|---|---|---|---|---|---|
| `0.550` | 0.845 | 0.857 | 0.870 | 0.870 | 0.870 | 0.853 |
| `0.600` | 0.845 | 0.857 | 0.870 | 0.870 | 0.870 | 0.853 |
| `0.625` | 0.845 | 0.857 | 0.870 | 0.870 | 0.870 | 0.853 |
| **`0.650`** | 0.857 | 0.857 | 0.870 | **0.870** | 0.870 | 0.853 |
| `0.675` | 0.841 | 0.841 | 0.853 | 0.853 | 0.853 | 0.836 |
| `0.700` | 0.836 | 0.836 | 0.848 | 0.848 | 0.848 | 0.831 |
| `0.750` | 0.825 | 0.825 | 0.825 | 0.825 | 0.825 | 0.806 |
| `0.800` | 0.800 | 0.800 | 0.800 | 0.800 | 0.800 | 0.780 |

## Ablation summary on updated labels (36 pos / 24 neg)

| variant | ROC-AUC | PR-AUC | F1@0.65 (TP/FP/FN) | 5-fold CV F1 | unlabeled matches |
|---|---|---|---|---|---|
| 6-term prior (`main`, `M=0.074`) | 0.871 | 0.847 | 0.853 (29/3/7) | 0.836 | 393 |
| Drop `tri` only (`4/7 cont + 3/7 jac`, `M=0.074`) | 0.878 | 0.846 | 0.870 (30/3/6) | 0.870 | 441 (+53/-5/~1) |
| Drop `tri` & `m` (`0.40 cont + 0.40 jac + 0.12 g + 0.08 (1-d/R)`, `M=0.08`) | 0.884 | 0.846 | 0.870 (30/3/6) | 0.870 | 414 (+27/-6/~2) |
| **`V2_IDF` (`0.40 cont + 0.40 jac + 0.15 g + 0.05 (1-d/R)`, `M=0.08`)** | **0.884** | **0.847** | **0.870 (30/3/6)** | **0.870** | **418 (+31/-6/~2)** |
| `V2_noIDF` (same weights, unweighted tokens, `M=0.08`) | 0.887 | 0.849 | 0.882 (30/2/6) | 0.882 | 394 (+28/-27/~1 vs base) |

Why IDF was retained despite `V2_noIDF` reaching 0.882 on the 60 labels: `V2_noIDF`'s labeled gain comes solely from flipping one negative (`970788353709375898`, *Mulberry Cottage*), whereas on the 2,000 unlabeled listings removing IDF causes `+15` gains (many generic phrase matches such as *Apartment in Peñíscola* vs. *Apartment in Peñismar* and *LA CORTE DI ALE* vs. *la corte di colombo favignana*) and `-39` losses (mostly clear bilingual/distinctive-name matches such as *Beautiful Apartment in Itacorubi - Floripa DVM0202* vs. *Lindo Apartamento em Itacorubi - Floripa DVM0202* and *Brunswick Plantation 2503L*).

Additional threshold / R1 checks on `V2_IDF`:
- Band `0.65 <= S < 0.70` (with margin `M = 0.08`): 41 unlabeled pairs accepted (35 with matching guest capacity).
- Removing R1 (`is_room`) lifts labeled F1 to `0.886` (`31/3/5`, recovering *The Peaks 1*) and adds 11 unlabeled pairs (9 with matching capacity).

## Error analysis: 9 labeled errors + 1 unlabeled provisional error

| listing | error | Airbnb / Booking | S (rival) | note |
|---|---|---|---|---|
| 1262110098198429389 | missed (labeled) | Pleasant and fully equipped studio in Montreuil - II / studio lumineux et moderne a montreuil ii | 0.367 (0.347) | English vs French; true candidate `12910960` scores 0.334 |
| 4751284 | missed (labeled) | Firenze Rentals Ponte Vecchio / ponte vecchio charming apartment firenze | 0.737 (0.697) | `154 m` neighbor beats true candidate `1256878` (`0.694` at `9 m`); fails margin |
| 751968372447118337 | missed (labeled) | The Peaks 1 at Grampians' Edge by Tiny Away / The Peaks 1 | — (true 0.712) | `"Private room in cabin"` triggers R1 (`n_rooms = 1`) |
| 48222117 | missed (labeled) | Baltischer Hof Apartment 27 / Seestern Whg 2 27 | 0.201 (0.000) | true NOVASOL slug omits `27` -> R4 (`0.249`) |
| 17655350 | missed (labeled) | Steps to the Green Line & Minutes from Boston! #36 / A Stylish Stay w/ a Queen Bed, Heated Floors.. #36 | 0.135 (0.000) | shares only `#36`, `g = False` |
| 25995498 | missed (labeled) | A-15214-a Three bedroom apartment with balcony and / diamant baska voda | — (true 0.199) | unrelated code vs resort slug; R4/R5 |
| 32323946 | invented (labeled) | Luxury Apartments Rova - Dana Apartment / Rova Apartment | 0.769 (0.335) | complex name matches, unit `Dana` absent on Booking |
| 17385879 | invented (labeled) | Ocean Club 206 / Ocean Club Villas D206 | 0.702 (0.000) | one-sided unit letter `D` bypasses R3; guests 6 vs 4 |
| 970788353709375898 | invented (labeled) | Mulberry Cottage / Mulberry | 0.697 (0.437) | 137 m, guests 6 vs 4; `"Mulberry"` alone gets high IDF |
| 20013264 | provisional FP (unlabeled) | RivApartmentsDowntowN Travel / RivApartmentsDowntowN Love | 0.654 (0.459) | 8 m, guests 4/4; shared rare operator token dominates distinct unit word `Travel` vs `Love` |

No longer an error: `555644034833092566` (*Happy Lloret*, now matched at `S = 0.656`, `rival = 0.198`).
