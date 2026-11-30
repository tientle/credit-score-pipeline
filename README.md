# Evaluating Creditworthiness Beyond Traditional Credit Scores

Duke MIDS — Data Engineering Final Project
Team 8

## Project Overview

A reproducible data engineering pipeline comparing
traditional credit-score-based lending models with
models incorporating additional borrower information
and economic indicators.

## Data Sources

- LendingClub loan data
- FRED unemployment data

## Documentation

- [Data sources & ingestion](docs/data_sources.md): sources, how to run ingestion, output contract, data facts and limitations
- [Data engineering principles](docs/principles.md): how the project demonstrates the Undercurrents of Data Engineering
- [Transformation & PostgreSQL storage](docs/transformation_storage.md): cleaning decisions, setup, validation, and handoff
- [Data dictionary](docs/data_dictionary.md): clean fields, units, types, and outcome rules
- [Storage ERD](docs/diagrams/storage_erd.md): primary keys, relationships, and analytical views
- [SQL analysis and models](docs/analysis_modeling.md): eligible population, leakage rules, chronological split, and dashboard exports

## Transformation and storage quick start

After the ingestion scripts finish, from the repository root:

```bash
python -m pip install -r requirements.txt
python -m src.transformation.pipeline
# Configure PostgreSQL in .env first; see the storage guide.
python -m src.storage.load
python -m pytest -q
```

The clean layer retains all valid loans. Modeling features and repayment
outcomes are separate. The training population is finished loans only
(`default_flag` is not null). See the
[analysis guide](docs/analysis_modeling.md) for that decision, the
chronological split, and the measured results. See the storage guide for
the economic publication-lag and revision limitations.
