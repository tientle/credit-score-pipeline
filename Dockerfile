# One image for the whole pipeline: Airflow + our project's Python libraries.
# Airflow's official image already has Python and Airflow installed, so we only
# add what our own code needs (polars, psycopg, scikit-learn, ...).
FROM apache/airflow:2.10.5-python3.11

# Install the project's libraries. Pinning apache-airflow to the image's version
# stops pip from accidentally upgrading or downgrading Airflow itself.
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==2.10.5" -r /tmp/requirements.txt

# Copy the project code so the image also works on its own (without volumes).
# docker-compose.yml mounts the live folder over this path during development.
WORKDIR /opt/airflow/project
COPY --chown=airflow:root . /opt/airflow/project

# Lets Airflow tasks (and `python -m src...`) import our `src` package.
ENV PYTHONPATH=/opt/airflow/project
