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
