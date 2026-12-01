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

### Running the Streamlit Dashboard with Docker

The Streamlit dashboard is integrated into the project's Docker Compose
infrastructure and shares the same Python 3.11 image as the Airflow pipeline.

Start the complete system:

```bash
docker compose up -d --build
```

Access the services:

- Airflow: http://localhost:8080
- Streamlit: http://localhost:8501

For a fresh installation, enable and trigger the `credit_score_pipeline`
DAG in Airflow to populate PostgreSQL and generate the analytical outputs.

#### Security and Reliability

The dashboard implements:

- A dedicated read-only PostgreSQL account (`dashboard_reader`).
- Read-only volume mounts for dashboard code and pipeline outputs.
- Automated health checks every 30 seconds.
- Automatic container restart if the application process stops unexpectedly.
- Cached data retrieval to reduce repeated database queries and file reads.

#### Monitoring and Troubleshooting

Check the dashboard's container status:

```bash
docker compose ps dashboard
```

Check application availability:

```bash
curl http://localhost:8501/_stcore/health
```

Inspect dashboard logs:

```bash
docker compose logs --tail=50 dashboard
```

#### Data Access Modes

The dashboard supports two modes:

- **Database mode:** Retrieves database summary information directly from
  PostgreSQL and uses exported analytical results for visualizations.
- **Snapshot mode:** Uses exported CSV and JSON files without requiring
  a running database.

This design supports both local pipeline integration and standalone
dashboard deployment.
