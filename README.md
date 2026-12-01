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
- [Infrastructure](docs/infrastructure.md): Docker, Airflow DAG, CI, and end-to-end integration test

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

## Run the full pipeline with Docker and Airflow

```bash
cp .env.example .env   # set your own passwords
docker compose up -d --build
```

Open http://localhost:8080, switch on `credit_score_pipeline`, and trigger it.
See the [infrastructure guide](docs/infrastructure.md) for details.

## Local Dashboard Development

The dashboard uses Python 3.11 to maintain compatibility with the project's Docker and Airflow environments.

To set up a local development environment:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Verify dependency compatibility:

```bash
python -m pip check
```

Launch the Streamlit dashboard from the project root:

```bash
python -m streamlit run dashboard/app.py
```

The dashboard supports a read-only PostgreSQL connection when database credentials are configured and uses exported analytical results for snapshot-based access. Detailed pipeline quality information currently requires locally generated transformation metadata.

Virtual environments and database credentials should not be committed to version control.
