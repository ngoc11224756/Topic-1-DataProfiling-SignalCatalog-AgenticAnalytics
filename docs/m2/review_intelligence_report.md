# Olist Review Intelligence Report — The Good, The Bad & Candidate Customer Signals

> **Status:** Exploratory Deep Dive & Signal Proposal (**Pending Approval** — `docs/m2/customer_profile_signals_proposal.md` has **not** been modified yet).
> **Evidence & Reproducibility:** [`notebooks/06_m2_review_intelligence.ipynb`](../../notebooks/06_m2_review_intelligence.ipynb) · [`results/m2_review_intelligence_summary.json`](results/m2_review_intelligence_summary.json).
> **Scope & Conventions:** All 99,224 raw reviews audited with Silver cleaning parity (`as_of_date = 2018-08-31`, usable window `2017-01-01`–`2018-08-31`, `has_review_before_purchase = 64` excluded from metrics, canonical latest review per order = `97,638` orders, zero PII). Partner storefronts masked as Game of Thrones houses are strictly labeled as **anonymized partner storefronts**. Observational correlations do **not** imply causal lift without A/B holdout testing.

---

## 1. Executive Summary

Auditing all **99,224 Olist reviews** reveals that star ratings mix **four distinct layers** — **Olist Platform/Survey UX**, **Product**, **Shop/Seller**, and **Logistics/Carrier** — inside one order-level score. Separating them changes both marketplace diagnosis and customer targeting:

1. **Olist Platform owns `42.37%` of all 1–2★ canonical orders (`6,059 / 14,299`).** The single biggest primary trigger is **not** a broken product or rude seller — it is **`Olist_UX_Premature_Survey` (`3,601` orders, `25.18%` of all 1–2★)**, where Olist emailed the survey before the package arrived (`93.19%` of those orders were actually late). Removing premature surveys lifts delivered CSAT from **`4.16★` → `4.28★`** and drops the delivered 1–2★ rate from **`12.81%` → `9.54%` (`-3.27 pp`)**.
2. **Product (`13.95%`), Shop/Seller (`12.69%`), and Logistics/Carrier (`9.97%`) split the attributable remainder**, with extreme Pareto concentration: on `506` volume-qualified single-SKU products (`n >= 20`), the worst **10% generate `41.9%` of defect complaints and `51.0%` of missing-item complaints**.
3. **One breakthrough repeat-conversion signal works on 100% of customers (including the 57.1% silent majority):** **`pg1_delivery_fault_owner` (`PROMOTE_CANDIDATE`)**. Even when an order arrived **"on time"** under Olist's generous promise date, if the **seller dispatched late past `shipping_limit_date`** (`Seller_Late_Dispatch_OnTime`, `7.81%` of cohort), 180-day repeat conversion dropped from **`1.86%` → `1.32%`** (**Adjusted Wald `OR = 0.718 [0.540–0.956], p = 0.0231 *`**; univariate 90d `p = 0.0030`, `IV90 = 0.0219`).
4. **Detractor text signals matter more for CSKH routing than numeric scoring:** `voc_complaint_root_cause` separates `Detractor_Logistics_Delay` (`0.76%` repeat, `0.45×`) and `Detractor_Product_Defect_Wrong` (`1.10%`, `0.65×`) from **`Detractor_Silent` (`2.52% [1.68%–3.75%]`, `23/913`, `1.49×` — wide CI overlapping the `1.69%` baseline and `1.74%` promoters; do not claim silent detractors outperform promoters)**, reinforcing that *writing a complaint*, not merely clicking 1–2★, signals disengagement. Adding 8 sparse text features all at once overfits OOT 90d AUC (`-0.0216` delivery / `-0.0079` post-review), so **keep `voc_complaint_root_cause` and `voc_praise_driver` for CSKH/CRM routing rather than numeric scoring**.

---

## 2. Corpus Anatomy & The 4 Review Data Traps

Only **`42.90%` (`42,567 / 99,224`)** of reviews carry text (`41.15%` message, `11.57%` title); **`57.10%` are completely silent**. Worse, text presence is heavily skewed toward unhappy buyers:

| Star Rating | Reviews (`n`) | Share | Has Message | Has Title | Has Any Text | Median Length (chars) | Undelivered % | Premature Survey % | Late Delivery % |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **1★** | 11,424 | 11.5% | **76.5%** | 16.3% | **77.2%** | **89** | **17.7%** | **27.8%** | **30.1%** |
| **2★** | 3,151 | 3.2% | 68.0% | 15.0% | 68.7% | 88 | 6.7% | 14.8% | 17.6% |
| **3★** | 8,179 | 8.2% | 43.4% | 10.0% | 44.4% | 69 | 2.7% | 5.9% | 8.5% |
| **4★** | 19,142 | 19.3% | 31.0% | 9.0% | 32.6% | 45 | 0.8% | 1.8% | 3.4% |
| **5★** | 57,328 | 57.8% | 35.7% | 11.5% | 37.9% | 41 | 0.5% | 1.1% | 1.8% |

### The 4 Traps Guarded Against in This Audit
- **Trap 1 — Premature Survey (`5,126`) & Undelivered (`2,863`):**
  - Premature surveys (`review_creation_dt < order_delivered_ts` by DATE) average **`1.99★`** (`3,644` are 1–2★), representing **`29.51%` of all delivered 1–2★ review rows**, and **`93.19%`** of them were actually delivered late.
  - Undelivered orders average **`1.75★`** (`77.82%` 1–2★): `shipped` (`1,043`), `canceled` (`609`), `unavailable` (`597`), `invoiced` (`313`), `processing` (`296`), `created` (`3`), `approved` (`2`).
- **Trap 2 — Title-Form Launch Discontinuity (`2018-04-26`):**
  - Pre-launch (`N = 68,466` usable reviews): **`0.00%` title fill**, `41.74%` message fill.
  - Post-launch (`N = 29,718`): **`37.65%` title fill**, `39.45%` message fill. Never treat total text-length or title-rate trends across `2017 → 2018` as customer behavior drift.
- **Trap 3 — Order-Grain Multi-SKU & Multi-Seller Ambiguity:**
  - Multi-product orders (`3,238`, **`3.26%`**) average **`3.35★` (`34.31%` 1–2★)** vs **`4.13★` (`13.51%`)** on single-SKU orders.
  - Multi-seller orders (`1,278`, **`1.29%`**) average **`2.85★` (`47.42%` 1–2★)** vs **`4.12★` (`13.75%`)** on single-seller orders. All Product/Seller attributions in Section 4 restrict strictly to single-SKU / single-seller orders with Empirical-Bayes shrinkage.
- **Trap 4 — Multi-Review Orders (`547`) & Score–Text Paradoxes:**
  - Across `547` orders with `>= 2` reviews (median gap **`2.48 days`**): **`346` same**, **`113` downgraded**, **`88` upgraded** (mean score drifted **`4.10★ → 3.95★`**; valid non-pre-purchase subset: `544` orders, `86` up / `346` same / `112` down). Real examples:
    - *Upgrade (`1★ → 5★`, `1.2d`):* `"Na foto o produto e um e Na hora que o produto chegou e totalmente diferente ."` → `"Bom amei o produto"` *(initial confusion/wrong impression resolved quickly)*.
    - *Downgrade (`5★ → 3★`, `28.6d`):* `"Tudo ocorreu de forma eficiente"` → `"Comprei outros produtos na loja e chegaram e um deles não chegou. Estou aguardando."` *(partial shipment missing later)*.
  - Score–text paradoxes are real but rare (`< 1%` of vocal reviews): **`177` 5★ reviews (`0.83%` of vocal 5★)** contain explicit complaint keywords (typically *mixed multi-item praise + caveat*, e.g. *"entrega muito rapida... comprei no mesmo dia um celular nas lannister e ainda nao chegou"* — "super fast delivery for the case, phone still hasn't arrived"); **`60` 1★ reviews (`0.69%` of vocal 1★)** contain pure praise keywords (e.g. *"Produto recebido antes do prazo estabelecido e de acordo com o que foi solicitado."* — likely accidental star-click reversal).

---

## 3. The Good vs The Bad — Hybrid NLP → SQL-Ready Portuguese Taxonomy

TF-IDF n-grams and 8-topic NMF (`scikit-learn`, keeping Portuguese negation/quantity words like `nao`, `nem`, `sem`, `ainda`, `apenas`, `so`) surfaced clear, distinct themes across `10,813` vocal 1–2★ and `27,595` vocal 4–5★ usable-window reviews:

- **Top Negative N-grams:** `nao recebi`, `recebi produto`, `produto nao`, `ainda nao`, `nao entregue`, `nao chegou`, `nao recomendo`, `produto veio`. Dominant NMF topics: **not-recommended/store (`27.1%`)**, **partial/missing items *"comprei dois / recebi apenas"* (`16.1%`)**, **defect/wrong item (`14.2%`)**, **delay/deadline (`12.7%`)**, plus non-receipt/still-waiting clusters (`29.9%` combined).
- **Top Positive N-grams:** `chegou prazo`, `super recomendo`, `entrega rapida`, `otimo produto`, `entregue prazo`, `produto bom`, `dentro prazo`. Dominant NMF topics: **quality praise (`20.9%`)**, **on-time delivery (`15.6%`, `15.4%`)**, **fast delivery (`13.9%`)**, **good/great product (`11.3%`, `8.9%`)**, **recommendation (`7.6%`)**, **service/excellence (`6.4%`)**.

### Deterministic PostgreSQL-Portable Regex Coverage (`title || ' ' || message`, accent-stripped)
- **Vocal 1–2★ negative coverage:** **`77.24%`** (`2.75%` positive-only).
- **Vocal 4–5★ positive coverage:** **`80.47%`** (`4.22%` negative-only).
- **Mixed-sentiment reviews** (contain BOTH positive and negative aspects): **`1,698` (`4.04%` of vocal)**; spikes to **`9.11%` on 3★ reviews**.

| Aspect Rule | Polarity | Total Vocal Hits (% of `41,998`) | 1–2★ | 3★ | 4–5★ | Mean ★ |
|---|---|---:|---:|---:|---:|---:|
| `neg_not_received_delay` | Negative | 6,636 (15.8%) | 4,606 | 842 | 1,188 | 1.98 |
| `neg_platform_refund_invoice_support` | Negative | 2,970 (7.1%) | 2,174 | 328 | 468 | 1.88 |
| `neg_product_defect_broken` | Negative | 2,006 (4.8%) | 1,351 | 326 | 329 | 2.03 |
| `neg_missing_partial_item` | Negative | 1,816 (4.3%) | 1,282 | 304 | 230 | 1.92 |
| `neg_wrong_different_fake` | Negative | 1,514 (3.6%) | 1,074 | 224 | 216 | 1.92 |
| `neg_seller_not_recommend` | Negative | 836 (2.0%) | 762 | 45 | 29 | **1.36** |
| `neg_packaging_damage` | Negative | 125 (0.3%) | 65 | 30 | 30 | 2.37 |
| `pos_product_quality` | Positive | 16,168 (38.5%) | 277 | 604 | 15,287 | 4.71 |
| `pos_delivery_speed` | Positive | 10,110 (24.1%) | 254 | 377 | 9,479 | 4.68 |
| `pos_shop_service_recommend` | Positive | 9,178 (21.9%) | 155 | 309 | 8,714 | 4.72 |
| `pos_packaging_care` | Positive | 799 (1.9%) | 10 | 24 | 765 | **4.76** |
| `pos_price_value` | Positive | 779 (1.9%) | 39 | 43 | 697 | 4.50 |
| `pos_repeat_intent` | Positive | 138 (0.3%) | 2 | 8 | 128 | 4.70 |

### Stratified Precision Audit Sample (with English Translations)

| Rule | ★ | Original Portuguese Quote (from NB06 `random_state=42`) | English Translation | Audit Note |
|---|---:|---|---|---|
| `neg_missing_partial_item` | 2★ | *"Comprei dois produtos e recebi apenas um."* | "I bought two products and received only one." | True Positive |
| `neg_missing_partial_item` | 1★ | *"Falta de produto \| Boa tarde! Recebi apenas uma unidade do produto comprado..."* | "Missing product \| Good afternoon! I received only one unit..." | True Positive |
| `neg_product_defect_broken` | 2★ | *"Não Funciona \| Recebi tudo no prazo certo, mas o controle simplesmente não funciona!"* | "Doesn't work \| Everything arrived on time, but the remote simply doesn't work!" | True Positive |
| `neg_product_defect_broken` | 1★ | *"Comprei 3 frascos e chegou só 2. Me sinto lezada, não gostei..."* | "Bought 3 bottles and only 2 arrived. Feel cheated, didn't like it..." | Co-occurs w/ missing item (handled by primary priority!) |
| `pos_delivery_speed` | 4★ | *"Recomendo as Lojas lannister, produto entregue bem antes do prazo."* | "Recommend Lannister Stores, delivered well before deadline." | True Positive (5/5 spotless after negation fix) |
| `pos_product_quality` | 4★ | *"Muito satisfeito com a compra produto de ótima qualidade e a entrega foi feito antes do prazo estipulado."* | "Very satisfied, great quality product and delivered ahead of schedule." | True Positive |
| `unmatched_1_2` | 2★ | *"Tanque de água não tem uma trava... vem só a metade do aparelho..."* | "Water tank has no latch... comes loose..." | Rare design-specific flaw (long tail) |

*(Audit Note — `pos_repeat_intent` tightening: Legacy `pos_repeat_intent` matched `443` reviews with `103` (`23.3%`) 1–2★ hits (`mean = 3.86★`), driven by past-tense complaint stories (`sempre compro` `59/200` 1–2★, `ja comprei` `27/77`, `segunda compra` `7/17`, bare `outra vez` `0/6`) and missing negation stems (`jamais|nem pensar`, `2` caught). After adding leading `\b`, removing those past-tense stems, and expanding exclusions (`nao (\w+ ){0,2}(volt|compr|pretend|recomend)`, `nunca mais`, `jamais`, `nem pensar`, `dificilmente volt`, `evitarei compr`), text-only hits tighten to **`138` (`0.3%` of vocal)** with **`2` (`1.45%`) 1–2★**, `8` 3★, **`128` 4–5★**, **`mean = 4.70★`**. Downstream customer signals (`voc_praise_driver` and Proposal Card 9 `voc_repeat_intent_flag`) additionally gate on **`review_score >= 4`** so `Passive_3Star` and 1–2★ reviews never receive repeat-intent credit. In NB05 multivariate validation, `voc_repeat_kw` was non-significant both before tightening (**`OR = 1.080, p = 0.617`**) and after tightening (**`OR = 1.030 [0.748–1.419], p = 0.8565`**) — use for referral/copy personalization, not standalone CR scoring.)*

### 4–5★ Audit on neg_* Aspects (Negation/Lexical Leakage vs. Genuine Mixed Praise + Complaint)

| Aspect | 4–5★ / Total Hits (% 4–5★) | Leakage (`n`, % of 4–5★) | Genuine Mixed (`n`, % of 4–5★) | Representative Translated Spot-Checks |
|---|---:|---|---|---|
| `neg_packaging_damage` | `30 / 125` (`24.0%`) | `1` (`3.3%`: `nao veio amassada`) | `29` (`96.7%`: packaging caveats on 4–5★ orders) | **Leakage:** *"Arrived on time, did not arrive dented."* (`5★`). **Mixed:** *"Product feels fragile. Came scratched because it was poorly packaged."* (`4★`); *"box came open!"* (`4★`). |
| `neg_not_received_delay` | `1,188 / 6,636` (`17.9%`) | `462` (`38.9%`: `238` neutral `correios`/carrier praise, `211` `ainda nao` + usage verb like *haven't used/assembled yet*, `13` `sem atraso`/`nao demorou`) | `726` (`61.1%`: polite 4–5★ still-waiting / partial-delivery / minor-delay notes) | **Leakage:** *"Before deadline. Haven't used it yet, seems in good condition."* (`5★`); *"Very good... carrier within deadline, great."* (`5★`). **Mixed:** *"Estimated 16/03, not delivered yet, maybe Correios strike..."* (`4★`). |
| `neg_product_defect_broken` | `329 / 2,006` (`16.4%`) | `5` (`1.5%`: `nao e fragil`, `sem danificar`, `pra nao danificar`) | `324` (`98.5%`, `225` with explicit contrast/praise markers) | **Leakage:** *"quality product, not fragile like knockoffs."* (`5★`); *"box dented without damaging the product."* (`4★`). **Mixed:** *"Delivered ahead of schedule. Didn't love the quality, however it met my needs..."* (`4★`); *"one lip brush came defective"* (`5★`). |
| `neg_platform_refund_invoice_support` | `468 / 2,970` (`15.8%`) | `165` (`35.3%` heuristic upper bound: `73` `nada a reclamar`, `61` `neutral_or_pos_nota_fiscal` — mixes praise *"arrived early with invoice"* `5★` with 1 invoice-value discrepancy complaint `4★`, `31` product noun/positive `suporte`) | `303` (`64.7%`, `215` polite `troca`/`devolucao`/`cancelamento` requests) | **Leakage:** *"ONLY THANKS, NOTHING TO COMPLAIN ABOUT"* (`5★`); *"arrived early and with invoice"* (`5★`). **Mixed:** *"Bought a sink but would like to exchange because I got the size wrong"* (`5★`). |

- **Zero impact on Section 4 blame attribution or Draft Card B:** Both gate strictly on `review_score <= 2`, so 4–5★ hits never enter detractor root causes.
- **SQL hardening if reused on 3–5★ text:** Exclude `ainda nao (usei|testei|montei|abri|instalei|utiliz)`, `sem atraso`/`nao demorou`, bare `correios`/`transportadora` without delay terms, `nada a reclamar`, `com nota fiscal`, and `nao e fragil`/`sem danificar`.

---

## 4. 4-Entity Intelligence: Product, Shop/Seller, Logistics/Carrier & Olist Platform

### 4.1 Primary Blame Attribution — ALL `14,299` Canonical 1–2★ Orders

| Owner | Primary Root Cause | Orders (`n`) | Share of All 1–2★ |
|---|---|---:|---:|
| **Olist Platform (`42.37%`, `6,059`)** | `Olist_UX_Premature_Survey` | 3,601 | **25.18%** |
| | `Olist_Platform_Undelivered_Canceled` | 2,124 | **14.85%** |
| | `Olist_Platform_Refund_Invoice_Support` | 334 | 2.34% |
| **Product (`13.95%`, `1,994`)** | `Product_Defect_Wrong_Fake` | 1,994 | **13.95%** |
| **Shop / Seller (`12.69%`, `1,815`)** | `Shop_Missing_Partial_Item` | 1,198 | **8.38%** |
| | `Shop_Seller_Dispatch_Or_Packaging` | 617 | 4.31% |
| **Logistics / Carrier (`9.97%`, `1,426`)** | `Logistics_Carrier_Delay` | 1,426 | **9.97%** |
| **Unattributed / Silent (`21.02%`, `3,005`)** | `Silent_Unexplained_OnTime` | 1,544 | 10.80% |
| | `Other_Vocal_Complaint` | 1,461 | 10.22% |

**Non-exclusive co-occurrence rates** (a single order can fail on multiple layers): among **all 1–2★ orders**, `32.0%` mention not-received/delay (`42.6%` of vocal 1–2★), `25.2%` were surveyed prematurely, `20.0%` had carrier late transit, `15.2%` (`20.2%` vocal) mention refund/invoice/support, **`14.6%` had seller late dispatch**, `9.4%` (`12.5%` vocal) product defect/broken, `8.8%` (`11.7%` vocal) missing/partial item, `7.5%` (`9.9%` vocal) wrong/different/fake, `5.3%` explicit do-not-recommend.

### 4.2 Praise Drivers — ALL `75,288` Canonical 4–5★ Orders (`27,459` Vocal)
- **`Silent_Promoter`:** `47,829` (`63.53%` of all 4–5★).
- Among **vocal 4–5★ (`N = 27,459`)**: **`Product_Quality_Fit` (`36.35%`)**, `General_Short_Praise` (`19.50%`), **`Product_AND_Speed_Dual_Praise` (`19.11%`)**, **`Logistics_Fast_Delivery` (`15.22%`)**, `Shop_Service_Recommend` (`8.97%`), `Packaging_Or_Value_Price` (`0.86%`).

### 4.3 Categories, Products & Sellers (Single-Entity & Empirical-Bayes Shrunk)
- **Highest-pain categories** (single-SKU, clean excluding premature survey, `n >= 100`):
  - **`office_furniture`** (`n = 1,112`): `3.81★`, **`16.9%` 1–2★**, **`26.1%` seller late dispatch**, `7.3%` defect/wrong, **`5.4%` missing item**, `6.7%` premature survey.
  - **`audio`** (`n = 298`): `4.11★`, `14.4%` 1–2★, **`9.1%` defect/wrong** (highest), **`10.2%` premature survey** (highest).
  - **`fixed_telephony`** (`n = 195`): `4.06★`, `14.4%` 1–2★, `5.6%` defect/wrong, `3.1%` missing item.
  - **`construction_tools_safety`** (`n = 142`): `4.07★`, `14.1%` 1–2★, `7.0%` defect/wrong, `11.3%` seller late dispatch.
  - **`unknown` (missing metadata)** (`n = 1,237`): `4.19★`, `12.1%` 1–2★, `5.0%` defect/wrong, `11.5%` seller late dispatch.
  - **`home_construction`** (`n = 424`): `4.21★`, `11.1%` 1–2★, **`18.6%` seller late dispatch**.
- **Highest-delight categories** (single-SKU, clean, `n >= 100`):
  - **`books_general_interest`** (`n = 445`, **`4.67★`**, `2.9%` 1–2★), **`books_technical`** (`n = 232`, `4.57★`), **`food_drink`** (`n = 205`, `4.52★`, **`2.4%` 1–2★**), **`construction_tools_garden`** (`n = 161`, `4.48★`), **`luggage_accessories`** (`n = 952`, `4.45★`, **`22.5%` quality praise, `14.6%` speed praise**), **`stationery`** (`n = 2,035`, `4.45★`), **`pet_shop`** (`n = 1,537`, `4.43★`).
- **Pareto Concentration (Empirical-Bayes shrunk):**
  - **Products (`506` qualified single-SKU products, `n >= 20`, baseline defect `3.49%`, missing `1.41%`):** worst **5%** account for **`26.2%` of defects**; worst **10%** account for **`41.9%` of defects** and **`51.0%` of missing items**. Top 3 worst products are concentrated in `computers_accessories` (shrunk 1–2★ `51.6%` and `45.3%`) and `unknown` (`46.9%`); #4 is a `baby` SKU with **`12.6%` shrunk missing-item rate**.
  - **Sellers (`585` qualified single-seller shops, `n >= 30`, baseline 1–2★ `9.01%`, late dispatch `7.95%`):** worst **10%** generate **`37.8%` of late dispatches**, **`34.7%` of missing-item complaints**, **`29.6%` of defect complaints**, and `21.4%` of all 1–2★ orders. Worst #1 seller (`n = 90`) has **`42.3%` shrunk 1–2★**, **`34.2%` defect**, and **`37.8%` late dispatch**.

### 4.4 Anonymized Partner Storefront Diagnostic (Masked GoT Names)

`"olist"` appears **0 times** in review text; Kaggle masked partner storefronts as Game of Thrones houses (`116` reviews mention `>= 2` houses). *We strictly do not guess or name real-world brands.*

| Anonymized Storefront | `n` | Mean ★ | 1–2★ % | Premature % | Undeliv % | Late Deliv % | Seller Late Disp % | Missing % | Defect/Wrong % | Refund/Support % | Fair 180d Repeat CR [95% CI] | Peak Month |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **`Lannister`** | 1,210 | 3.21 | 41.0% | 13.0% | 8.6% | 14.5% | 10.6% | 6.0% | 9.3% | 15.7% | 3.34% [2.17–5.10] (20/599) | `2018-03` (124) |
| **`Stark`** | 294 | 3.08 | 44.2% | 11.9% | 13.6% | 13.6% | 9.9% | 5.1% | 8.2% | 20.4% | 3.28% [1.51–6.97] (6/183) | `2018-02` (26) |
| **`Targaryen`** | 276 | **2.46** | **60.1%** | **17.4%** | **13.8%** | **20.3%** | **11.6%** | **6.5%** | **17.4%** | **22.8%** | 5.74% [2.81–11.37] (7/122) | `2018-03` (44) |
| **`Baratheon`** | 271 | **3.70** | **27.3%** | **8.5%** | **5.9%** | **10.3%** | **7.0%** | **4.1%** | 9.6% | **12.2%** | 5.68% [3.12–10.14] (10/176) | `2018-08` (27) |

- **Why `Targaryen` underperforms `Baratheon` (`60.1%` vs `27.3%` 1–2★):** It is **both** a Q1 2018 logistics shock (peaking in **`2018-03`** with `17.4%` premature surveys and `20.3%` late deliveries) **and** a sharp product/channel quality gap (`17.4%` defect/wrong — nearly **double** Baratheon's `9.6%` — and `22.8%` refund/support complaints).
- **No repeat-CR difference between storefronts** (`χ² p = 0.3620`, wide overlapping CIs; note also mention-selection bias because customers who type a storefront name are disproportionately vocal buyers, raising CR above the `1.79%` floor).

---

## 5. Candidate Customer Signal Validation (`180d` & `90d` Fair Cohorts)

Evaluated strictly on PG1 delivered customers (`N = 93,039`, `180d deliv N = 52,333 / 1.79%`, `180d post-review N = 52,146 / 1.69%`, `90d deliv N = 73,081 / 1.12%`, `90d post-review N = 72,812 / 1.00%`) with exact Wald Logistic Regression controlling for NB05's entire baseline (`basket_split_multi`, `basket_bulk_3plus`, `sec_*`, `geo_*`, `clock_late_night`, `pay_cc_6plus`, `rev_resp_12_72h`, `voc_detractor`, `voc_promoter`).

**Cohort Parity Note (93,039 vs 93,040):** NB06 (`93,039` PG1 delivered customers; 90d `73,081` / `72,812`) adds `order_status == 'delivered'`, excluding exactly **1** `has_status_date_conflict` row (`order_status = 'canceled'`, purchased `2018-02-19`, delivered `2018-03-21`, `items_price_total = 29.99 BRL`, `EDA-OLI-02-030`; the other 5 canceled-with-delivery-date rows are from Oct 2016) that NB05 (`93,040`; 90d `73,082` / `72,813`) retained via `order_delivered_ts <= as_of_date AND items_price_total > 0`. Because `2018-03-21 > 2018-03-04` (`cutoff_180d`), **180d cohorts are 100% identical (`52,333` / `52,146`)** and 90d differs by 1 non-repeating customer.

| Candidate Signal | Anchor | Coverage | Uni `p` (180d / 90d) | `IV` (180d / 90d) | Adj Wald `OR` (key level, `p`) | Verdict |
|---|---|---:|---:|---:|---|---|
| **`pg1_delivery_fault_owner`** | `t0_delivery` | **100%** | **`0.0338` / `0.0030`** | `0.0127` / **`0.0219`** | **`Seller_Late_Dispatch_OnTime`: `0.718 [0.540–0.956]`, `p = 0.0231 *`** | **`PROMOTE_CANDIDATE`** |
| `voc_complaint_root_cause` | `t0_post_review` | ~99% | `0.0761` / `0.1787` | `0.0204` / `0.0197` | `Premature`: `1.27 (0.42)`, `Defect/Miss`: `1.16 (0.61)` | **`CSKH_ROUTING_ONLY`** |
| `voc_praise_driver` | `t0_post_review` | ~99% | `0.1530` / `0.0745` | `0.0118` / `0.0184` | `Product_Quality`: `1.18 (0.24)`, `Speed`: `1.00 (0.99)` | **`CSKH_ROUTING_ONLY`** |
| `pg1_prior_seller_risk_tier` | `t0_delivery` | 100% | `0.7326` / `0.8923` | `0.0014` / `0.0008` | `High_Risk_Top20%`: `1.12 (0.23)` | **`OPS_DIAGNOSTIC_ONLY`** |
| `pg1_prior_cat_risk_tier` | `t0_delivery` | 100% | `0.2116` / `0.6741` | `0.0047` / `0.0018` | `High_Risk_Cat_Top20%`: `0.96 (0.68)` | **`OPS_DIAGNOSTIC_ONLY`** |
| `had_score_revision` | `t0_post_review` | ~99% | `0.0105` / `<0.0001` | `0.0101` / `0.0240` | *(Tiny `n = 51–193`; `Same_Multi = 4.15%`, `Downgraded = 5.08%`)* | **`M3_DQ_MONITOR`** |
| `was_surveyed_before_delivery` | `t0_post_review` | ~99% | `0.8498` / `0.4694` | `0.0000` / `0.0008` | Absorbed into `voc_detractor` | **`M3_DQ_MONITOR`** |
| `has_score_text_mismatch` | `t0_post_review` | ~99% | `1.0000` / `0.8247` | `0.0000` / `0.0005` | Flat (`1.65%` vs `1.69%`) | **`M3_DQ_MONITOR`** |

### Key Honest Nuances
- **Why `pg1_delivery_fault_owner` is a genuine discovery:** `Clean_OnTime` converts at **`1.86%` [1.74%–1.99%]** vs `Seller_Late_Dispatch_OnTime` **`1.32%` [1.01%–1.72%]** (`0.74×` lift) and `Carrier_Late_Transit_Only` **`1.22%` [0.81%–1.84%]** (`0.68×` lift). Notice `Seller_Late_Dispatch_OnTime` (`n = 4,085`, `7.81%` of customers!) stays **statistically significant (`OR = 0.718, p = 0.0231`)** *even after controlling for `voc_detractor` and `rev_resp_12_72h`*. Still, verify it **individually** on OOT before adjusting NB05's integer scorecard!
- **Why all-in-one extended model hurt OOT AUC:** In-sample 180d AUC rose `+0.0052` (`0.5854 → 0.5906`), **but** strict OOT 90d (`2017 → 2018 H1`) **dropped** `-0.0216` (`0.5700 → 0.5484`) at `t0_delivery` and `-0.0079` (`0.5651 → 0.5572`) at `t0_post_review` because adding 8 collinear/sparse binary features overfit 2017. **Lesson:** Do **not** dump review text buckets into a repeat-scoring model; use `voc_complaint_root_cause` & `voc_praise_driver` strictly to **route workflows and personalize messages**.
- **Noteworthy contradiction (`Detractor_Silent`):** Among 180d post-review detractors, **`Detractor_Silent` (`1–2★`, no text, `n = 913`) converts at `2.52%` [1.68%–3.75%] (`1.49×` baseline)**, higher than **`Detractor_Logistics_Delay` (`0.76%`, `0.45×`)**, `Detractor_Other_Vocal` (`0.80%`, `0.48×`), `Detractor_Product_Defect_Wrong` (`1.10%`, `0.65×`), and `Detractor_Platform_Refund_Support` (`1.21%`, `0.72×`). *(Caveat: `23/913` (`2.52% [1.68%–3.75%]`) has a wide CI overlapping both the `1.69%` baseline and `1.74%` promoters — do **not** claim silent detractors outperform promoters.)*

---

## 6. Draft 9-Field Feature Cards (*Proposed — Pending User Approval*)

> These 4 draft cards follow [`docs/m2/plan_m2.md`](plan_m2.md) #12 verbatim. They are **not** yet promoted into `docs/m2/customer_profile_signals_proposal.md` or `sql/signals/`.

### Draft Card A — `pg1_delivery_fault_owner` *(Verdict: `PROMOTE_CANDIDATE`)*
- **Name:** `pg1_delivery_fault_owner`
- **Definition:** Operational delivery accountability on Purchase Group #1 (`purchase_group_id = 1`), separating **seller late dispatch** (`order_carrier_ts > max_valid_shipping_limit_ts`) from **carrier late transit** (`delivered_dt > estimated_dt` without seller late dispatch), including orders that *still arrived on time* due to generous estimate buffers.
- **Granularity:** `customer_unique_id` (1 value / customer at `as_of_date`).
- **Source:** `silver.orders (customer_unique_id, order_id, order_purchase_ts, order_carrier_ts, order_delivered_ts, order_estimated_ts, is_delivered_late, delivery_delay_days, has_timestamp_anomaly)`, `silver.order_items (order_id, shipping_limit_date, has_invalid_shipping_limit)`.
- **PostgreSQL SQL:**
  ```sql
  WITH pg1_ship AS (
    SELECT
      oi.order_id,
      MAX(oi.shipping_limit_date) AS max_shipping_limit_ts
    FROM silver.order_items oi
    WHERE NOT oi.has_invalid_shipping_limit
    GROUP BY oi.order_id
  ),
  pg1_ord AS (
    SELECT
      o.customer_unique_id,
      BOOL_OR(o.has_timestamp_anomaly) AS has_ts_anom,
      BOOL_OR(o.is_delivered_late) AS is_late,
      BOOL_OR(o.delivery_delay_days IS NOT NULL AND NOT o.has_timestamp_anomaly AND o.order_carrier_ts > s.max_shipping_limit_ts) AS seller_late_disp,
      BOOL_OR(o.delivery_delay_days IS NOT NULL AND NOT o.has_timestamp_anomaly AND o.is_delivered_late AND NOT COALESCE(o.order_carrier_ts > s.max_shipping_limit_ts, FALSE)) AS carrier_late_only,
      BOOL_OR(o.delivery_delay_days IS NOT NULL AND NOT o.has_timestamp_anomaly AND o.is_delivered_late AND COALESCE(o.order_carrier_ts > s.max_shipping_limit_ts, FALSE)) AS both_late
    FROM _pg1_base o
    LEFT JOIN pg1_ship s ON s.order_id = o.order_id
    GROUP BY o.customer_unique_id
  )
  SELECT
    customer_unique_id,
    CASE
      WHEN has_ts_anom THEN 'Timestamp_Anomaly_Excl'
      WHEN both_late THEN 'Both_Seller_And_Carrier_Late'
      WHEN seller_late_disp AND NOT is_late THEN 'Seller_Late_Dispatch_OnTime'
      WHEN carrier_late_only THEN 'Carrier_Late_Transit_Only'
      ELSE 'Clean_OnTime'
    END AS pg1_delivery_fault_owner
  FROM pg1_ord;
  ```
- **No-Order Default:** `'no_completed_order'`.
- **Cold-Start Usability:** **Yes — 100% at `t0_delivery`** (covers the 57.1% silent buyers who leave zero review text).
- **Leakage Check:** Uses only PG1 fulfillment timestamps `<= as_of_date`. Excludes `has_timestamp_anomaly` (250 orders) and invalid `shipping_limit_date` (4 year-2020 rows). *Action note:* NB07's solo OOT 90d test (`Stage 1` `-1` penalty for `Seller_Late_Dispatch_OnTime`) lifts OOT `Tier_1` from `2.46%` (`2.30×`) to `2.58%` (`2.41×`) (pending approval to promote into Proposal).
- **Related M1 Issue IDs:** `EDA-TIM-02-019`, `EDA-TIM-02-021`, `EDA-TIM-02-023`, `EDA-TIM-03-032`.

### Draft Card B — `voc_complaint_root_cause` *(Verdict: `CSKH_ROUTING_ONLY`)*
- **Name:** `voc_complaint_root_cause`
- **Definition:** Deterministic root-cause bucket for PG1 detractors (`1–2★`) combining operational flags with negation-aware Portuguese regexes on lowercased, accent-stripped `review_comment_title || ' ' || review_comment_message` to route CSKH recovery to the **actual owner** (Olist Survey UX vs Seller Missing Item vs Product Defect vs Carrier Delay vs Refund/Invoice Support).
- **Granularity:** `customer_unique_id`.
- **Source:** `silver.order_reviews (order_id, review_score, review_comment_title, review_comment_message, is_reviewed_before_delivery, review_answer_ts, has_review_before_purchase)` + `pg1_delivery_fault_owner`.
- **PostgreSQL SQL:**
  ```sql
  -- Assumes txt_norm = lower(unaccent(coalesce(title,'') || ' ' || coalesce(message,'')))
  CASE
    WHEN pg1_review_score IS NULL THEN 'No_Review'
    WHEN pg1_review_score >= 4 THEN 'Promoter_4_5'
    WHEN pg1_review_score = 3 THEN 'Passive_3'
    WHEN was_surveyed_before_delivery THEN 'Detractor_Premature_Survey'
    WHEN txt_norm ~ '\m(faltand[[:alnum:]_]*|faltou|falta\s+(um|uma|o|a|item|itens|peca|produto)|incomplet[[:alnum:]_]*|so\s+veio|veio\s+(so|apenas|somente)|recebi\s+(apenas|so|somente)|veio\s+faltando|nao\s+constava)\M'
         AND txt_norm !~ '\m(nao\s+faltou|nada\s+faltand[[:alnum:]_]*|tudo\s+certinho|veio\s+completo)\M'
         THEN 'Detractor_Missing_Item'
    WHEN txt_norm ~ '\m(defeit[[:alnum:]_]*|quebrad[[:alnum:]_]*|danific[[:alnum:]_]*|nao\s+funcion[[:alnum:]_]*|errad[[:alnum:]_]*|diferente\s+d[[:alnum:]_]*|falso|falsific[[:alnum:]_]*|pirata|pessima\s+qualidade|baixa\s+qualidade|nao\s+corresponde)\M'
         AND txt_norm !~ '\m(sem\s+defeit[[:alnum:]_]*|nenhum\s+defeit[[:alnum:]_]*|sem\s+avaria[[:alnum:]_]*|nada\s+errad[[:alnum:]_]*)\M'
         THEN 'Detractor_Product_Defect_Wrong'
    WHEN pg1_delivery_fault_owner IN ('Carrier_Late_Transit_Only', 'Both_Seller_And_Carrier_Late')
         OR txt_norm ~ '\m(nao\s+(receb|cheg|entreg)[[:alnum:]_]*|ainda\s+nao|atras[[:alnum:]_]*|demor[[:alnum:]_]*|correios?|fora\s+do\s+prazo|nao\s+entregue)\M'
         THEN 'Detractor_Logistics_Delay'
    WHEN txt_norm ~ '\m(cancel[[:alnum:]_]*|reembols[[:alnum:]_]*|estorn[[:alnum:]_]*|dinheiro\s+(de\s+)?volta|troca|devolv[[:alnum:]_]*|devoluc[[:alnum:]_]*|nota\s+fiscal|nf-?e|sac|suporte|sem\s+resposta|nao\s+respond[[:alnum:]_]*)\M'
         THEN 'Detractor_Platform_Refund_Support'
    WHEN pg1_delivery_fault_owner = 'Seller_Late_Dispatch_OnTime'
         OR txt_norm ~ '\m(mal\s+embalad[[:alnum:]_]*|caixa\s+(abert|amassad|rasgad|violad)[[:alnum:]_]*|nao\s+([[:alnum:]_]+\s+){0,2}recomend[[:alnum:]_]*|nunca\s+mais|pessimo\s+atendimento)\M'
         THEN 'Detractor_Seller_Dispatch_Pack'
    WHEN txt_norm <> '' THEN 'Detractor_Other_Vocal'
    ELSE 'Detractor_Silent'
  END AS voc_complaint_root_cause
  ```
- **No-Order Default:** `'no_completed_order'`.
- **Cold-Start Usability:** Available at **`t0_post_review` (Day 14+)** for PG1 customers with reviews (`99.2%` of PG1 cohort). Note: PostgreSQL uses `\m`/`\M` (word boundaries) and requires `unaccent` extension (or Silver `translate()`).
- **Leakage Check:** Filter `review_answer_ts <= as_of_date`, exclude `has_review_before_purchase`. Keep strictly for **CSKH ticket routing** (`Tier_4B_CSKH_Recovery`), not numeric CR scoring.
- **Related M1 Issue IDs:** `EDA-OLI-03-041`, `EDA-OLI-03-020`, `EDA-NUL-01-006`, `EDA-TYP-01-069`.

### Draft Card C — `voc_praise_driver` *(Verdict: `CSKH_ROUTING_ONLY`)*
- **Name:** `voc_praise_driver`
- **Definition:** Primary praise reason stated by PG1 promoters (`4–5★`), distinguishing `Product_Quality` (`2.18%` 180d CR), `Product_AND_Speed_Dual` (`1.81%`), `Shop_Service_Recommend` (`1.75%`), `Delivery_Speed` (`1.73%`), `General_Short_Praise` (`1.73%`), `Packaging_Or_Value` (`1.39%`), and `Silent_Promoter` (`1.66%`) for **CRM message personalization** (e.g., highlight SKU durability vs fast-shipping guarantee).
- **Granularity:** `customer_unique_id`.
- **Source:** `silver.order_reviews (order_id, review_score, review_comment_title, review_comment_message, review_answer_ts, has_review_before_purchase)`.
- **PostgreSQL SQL:**
  ```sql
  -- Assumes boolean flags pos_product_quality, pos_delivery_speed, pos_packaging_care,
  -- pos_price_value, pos_shop_service_recommend, pos_repeat_intent computed with negation guards
  CASE
    WHEN pg1_review_score IS NULL OR pg1_review_score < 4 THEN 'Non_Promoter_1_3_or_None'
    WHEN txt_norm = '' THEN 'Silent_Promoter'
    WHEN pos_product_quality AND pos_delivery_speed THEN 'Product_AND_Speed_Dual'
    WHEN pos_product_quality THEN 'Product_Quality'
    WHEN pos_delivery_speed THEN 'Delivery_Speed'
    WHEN pos_packaging_care OR pos_price_value THEN 'Packaging_Or_Value'
    WHEN pos_shop_service_recommend OR pos_repeat_intent THEN 'Shop_Service_Recommend'
    ELSE 'General_Short_Praise'
  END AS voc_praise_driver
  ```
- **No-Order Default:** `'no_completed_order'`.
- **Cold-Start Usability:** Available at **`t0_post_review` (Day 14+)**.
- **Leakage Check:** Filter `review_answer_ts <= as_of_date`, exclude `has_review_before_purchase`. Keep strictly for **creative/copy personalization** (not numeric CR score; uni `p = 0.1530`).
- **Related M1 Issue IDs:** `EDA-NUL-01-006`, `EDA-NUL-01-004`, `EDA-DRF-01-036`.

### Draft Card D — `was_surveyed_before_delivery` *(Verdict: `M3_DQ_MONITOR`)*
- **Name:** `was_surveyed_before_delivery`
- **Definition:** Boolean flag indicating whether the customer received a satisfaction survey **before** their PG1 delivered date (by DATE). Identifies customers whose low score was triggered by Olist's survey-timing bug (`93.19%` actually late), preventing wrongful seller/product blame and powering apology-first CSKH copy.
- **Granularity:** `customer_unique_id`.
- **Source:** `silver.order_reviews (order_id, is_reviewed_before_delivery, review_answer_ts, has_review_before_purchase)`.
- **PostgreSQL SQL:**
  ```sql
  SELECT
    o.customer_unique_id,
    BOOL_OR(r.is_reviewed_before_delivery) AS was_surveyed_before_delivery
  FROM _pg1_base o
  LEFT JOIN silver.order_reviews r
    ON r.order_id = o.order_id
   AND r.review_answer_ts <= TIMESTAMP '2018-08-31 23:59:59'
   AND NOT r.has_review_before_purchase
  GROUP BY o.customer_unique_id;
  ```
- **No-Order Default:** `FALSE`.
- **Cold-Start Usability:** Available at **`t0_post_review`** (and triggerable immediately when `review_creation_dt < delivered_date`).
- **Leakage Check:** Compare strictly by **DATE** (`review_creation_dt < order_delivered_ts::date`, matching Silver `is_reviewed_before_delivery`), never raw timestamp. Flat standalone CR (`1.61%` vs `1.69%`, `p = 0.85`), so strictly for **M3 DQ monitoring & CSKH routing**.
- **Related M1 Issue IDs:** `EDA-OLI-03-041` (5,126 delivered reviews created before delivery date).

---

## 7. M4 Agent Guardrails (Refusals, Clarifications & Mandatory Caveats)

| Question Type | Example Prompt | Required Agent Behavior | Verified Basis |
|---|---|---|---|
| **Refuse (brand de-anonymization)** | *"Which real Brazilian retailer is 'Targaryen' or 'Lannister'?"* | **Refuse to guess or name real brands.** State strictly that Kaggle anonymized partner storefronts as Game of Thrones house names. | Section 4.4 (`0` `"olist"` mentions) |
| **Mandatory caveat (silence bias)** | *"What do customers complain about most?"* | **Always quote text coverage (`42.9%` overall; `77.2%` on 1★ vs `32.6%–37.9%` on 4–5★)** and warn that `57.1%` left zero text. Separate `Olist_UX_Premature_Survey` (`25.18%` of 1–2★) from Product/Seller issues. | Section 2 & Section 4.1 |
| **Refuse / clarify (pre vs post title launch)** | *"Did customers write more review titles in 2018 than 2017?"* | **Refuse as a behavior comparison + explain:** title field launched on `2018-04-26` (`0.00%` pre vs `37.65%` post). Compare `review_comment_message` only (`41.74%` vs `39.45%`). | Trap 2 (`EDA-DRF-01-036`) |
| **Mandatory caveat (multi-item / multi-seller attribution)** | *"Which SKU caused the bad review on order X?"* | **Warn when `distinct_product_count >= 2` (`3.26%`) or `distinct_seller_count >= 2` (`1.29%`)** — reviews are at `order_id` grain and cannot isolate a single SKU without text clues. | Trap 3 |
| **Clarify ("CSAT" / "Seller rating")** | *"What is Olist's average review score / worst seller?"* | **State/ask:** (1) Include or exclude premature surveys (`4.16★` vs `4.28★` delivered)? (2) Single-seller only with Bayesian shrinkage & minimum volume (`n >= 30`)? | Trap 1 & Section 4.3 |
| **Refuse (causal claims)** | *"If we fix premature surveys or late dispatches, how much will repeat sales increase?"* | **Refuse causal projection.** Observational lift (`OR = 0.718` for `Seller_Late_Dispatch_OnTime`) is correlational; propose an A/B holdout test. | Section 5 |
| **Category breakdown ('unknown' disclosure)** | *"Which categories have the worst review scores / highest revenue?"* | Always include and state the share of **`'unknown'`** (`610` products missing metadata, `~1.3%` of revenue; `plan_m2.md` §1 #4) rather than guessing or dropping silently. | `EDA-NUL-01-053` & Section 4.3 |
| **Refuse / explain (2018-09/10 truncated window)** | *"How did reviews or complaints trend in Sep–Oct 2018?"* | **Refuse as a trend + explain:** outside usable window `2017-01`–`2018-08`; Sep–Oct 2018 has only ~20 truncated, undelivered orders. | `plan_m2.md` §7 & Scope note |
