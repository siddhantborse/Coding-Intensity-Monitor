# Coding-Intensity-Monitor
a pipeline that takes in hospital claims both in batches and as a live stream, scores each claim and provider for upcoding risk, explains every flag, and retrains itself when the data changes. Built on Databricks with the full ML lifecycle.

## Project structure

```
coding-intensity-monitor/
├── README.md
├── databricks.yml          # Asset Bundle config (later)
├── src/
│   ├── generator/          # synthetic claims generator
│   ├── pipelines/          # bronze → silver → gold
│   ├── features/           # feature logic
│   ├── training/           # train + register
│   ├── scoring/            # batch + streaming scoring
│   └── monitoring/         # drift + retrain trigger
├── notebooks/              # exploration
├── tests/                  # unit tests
└── docs/                   # architecture diagram, notes
```
# Coding Intensity Monitor
End-to-end MLOps on Databricks that detects **hospital upcoding** (billing a stay at a higher
severity than the patient's condition supports) from batch + streaming claims, with monitoring,
drift-driven retraining and a gated champion/challenger promotion.

> All data is synthetic. No PHI. Hospital case mix and prices are calibrated on the public CMS
> "Medicare Inpatient Hospitals – by Provider and Service" dataset.

## Architecture
```mermaid
flowchart LR
  CMS[CMS public file] --> GEN[Synthetic claims generator]
  GEN -->|monthly files| VB[(Volume: batch_claims)]
  GEN -->|small files every few s| VS[(Volume: stream_claims)]
  GEN --> GT[(ml.ground_truth - answer key)]
  VB & VS -->|Auto Loader, 2 append flows| BR[bronze.claims]
  BR -->|7 expectations| SV[silver.claims - Auto CDC, latest version]
  BR -->|failed rules| Q[silver.claims_quarantine]
  SV --> G1[gold.drg_benchmarks] & G2[gold.provider_features] --> CF[gold.claim_features]
  CF --> TR[Training - LightGBM + MLflow] --> UC[UC Model Registry @champion]
  CF --> SC[Scoring job] --> INF[ml.claim_scores]
  UC --> SC
  INF --> MON[Monitoring: PSI, provider shift, delayed-label precision]
  MON -->|retrain needed| CH[Challenger] -->|gate| UC
  INF --> DB[AI/BI dashboard]
```

## The problem
Severity-split DRGs (e.g. heart failure 291/292/293) pay more when a secondary diagnosis is coded.
The challenge is separating **sicker patients** from **inflated coding**.

## Data (synthetic, calibrated)
- 200 real CMS hospitals with real case mix; 50,000 members; ~8,300 claims/month; Jan–Nov 2026
- 10 hospitals upcode from month 1; **3 more start in July (drift)**; 3 more in October
- Fingerprint: length of stay follows *true* severity, so upcoded claims are "severe on paper, short stay"
- Claim corrections (v2 adjusted/reversed) and **delayed labels** (30–90 days after submission)

## Pipeline (Lakeflow Declarative Pipelines)
- Auto Loader ingests batch + stream into one Bronze table (lineage: file, source, time)
- 7 data-quality expectations; failures kept in a quarantine table
- Auto CDC (SCD1) keeps the latest claim version even when versions arrive out of order

## Features (all point-in-time correct)
| Level | Feature | Signal |
|---|---|---|
| Hospital | `prov_oe_mcc_3m` | observed / expected severity-3 claims (case-mix adjusted) |
| Hospital | `prov_peer_z_oe_3m` | O/E vs all hospitals in the same month |
| Hospital | `prov_mcc_los_ratio_3m` | stay length on its severity-3 claims |
| Hospital | `prov_sev_shift_z` | last month vs its own history (added after drift) |
| Claim | `los_ratio` | stay ÷ normal stay for the billed DRG severity |
| Claim | `n_secondary_dx`, `age`, `severity`, `drg_family` | clinical plausibility |
| Patient | `prior_max_severity`, `prior_admits_12m` | history strictly before the claim |

Benchmarks frozen on Jan–Mar; hospital features from months M-2..M are used only for claims in M+1.
`provider_id` is deliberately excluded (learn behavior, not names).

## Results (out-of-time)
| Model | precision@100 | PR-AUC |
|---|---|---|
| Random | 0.012 | 0.012 |
| Rule: "severe + short stay" | 0.04 | 0.02 |
| Champion v2 (June test) | 0.34 | 0.30 |
| v2 vs **v5** (Oct+Nov pooled) | 0.40 → **0.42** | 0.338 → **0.357** |

## MLOps loop
MLflow tracking → UC registry with `@champion` / `@challenger` / `@previous_champion` →
incremental, idempotent scoring (MERGE on claim + version) → monitoring → retrain →
promotion gate (pooled PR-AUC up and precision@100 not worse) → one-line rollback.
Job: `refresh_bronze_silver → refresh_gold → score_claims` (file-arrival trigger).

## Incidents found and fixed (lessons)
1. **Double ingestion:** a flow identity change reset Auto Loader's checkpoint; detected with a
   `times_ingested` check, fixed with a full refresh. Silver stayed correct (idempotent CDC).
2. **Claims run-out:** grouping by discharge month created a fake drift alarm; use mature periods.
3. **Non-reproducible generator:** re-running cells changed the random sequence; fixed with per-month seeds.
4. **Concept drift invisible to PSI:** new cheaters' claims looked normal; caught by a provider-shift
   monitor and segment recall, not by data drift.
5. **Monitor false alarms:** PSI on near-empty months and z-scores with tiny variance; fixed with a
   minimum sample size and standard-error-based z.
6. **Bad challenger:** early stopping on one noisy month stopped at 7 trees; found by ablation; the
   promotion gate blocked it before production.

## Limitations
Synthetic data; O/E not age-adjusted; perfect labels (real life is positive-unlabeled);
the second drift wave was too small to evaluate.

## How to run (in order)
`notebooks/00_setup_check` → `notebooks/01_reference_data` → `src/generator/02_generate_claims` →
pipeline `src/pipelines/claims_pipeline.py` → `src/pipelines/gold_features_v2.sql` →
`src/training/05_train_model` → `src/scoring/06_score_claims` → `src/monitoring/07_monitor` →
`src/training/08_train_challenger` → `src/training/09_compare_promote` → job `claims_score_job`.