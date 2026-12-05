# Airflow image = official Airflow 3.4.0 + the finance pipeline's runtime deps,
# so tasks can run the pipeline's own scripts (decision D1a).
#
# Build context is the REPO ROOT (see airflow/docker-compose.yml), so this file
# reads the real requirements.txt instead of a copy that could drift. The root
# .dockerignore keeps .env, secrets/, data/ and backups/ out of the context.
#
# Python 3.13 matches the host venv and CI (one less source of mismatch).
FROM apache/airflow:3.4.0-python3.13

ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.13

COPY requirements.txt /tmp/requirements.txt

# Drop dev-only packages (notebooks, tests), then install with Airflow's
# constraints file: a tested set of versions that won't break Airflow itself.
# Pinning apache-airflow on the same line stops pip from up/downgrading it.
RUN grep -vxE '(jupyter|ipykernel|pytest|pytest-cov)' /tmp/requirements.txt > /tmp/requirements-airflow.txt \
 && pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      -r /tmp/requirements-airflow.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
