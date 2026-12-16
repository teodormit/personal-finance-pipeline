"""Learning DAG (spec 004). Triggered by hand; never writes anything.

Proves the three things the real period-close DAG will need:
  1. Airflow runs Python and passes results between tasks (XCom).
  2. Airflow reaches the warehouse read-only (`finance_warehouse` Connection,
     logged in as the SELECT-only role `airflow_reader`).
  3. The pipeline's code and dependencies import inside Airflow.

Shape:  say_hello >> [warehouse_ping, pipeline_importable] >> summary
"""

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

# Rule 1: nothing at module level touches the DB or imports heavy libraries.
# The dag-processor re-imports this file every ~30 s.


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 1, tz="Europe/Sofia"),
    catchup=False,
    default_args={"retries": 1, "retry_delay": pendulum.duration(seconds=30)},
    tags=["learning"],
)
def hello_finance():
    @task
    def say_hello() -> dict:
        return {"started_at": pendulum.now("Europe/Sofia").isoformat()}

    @task
    def warehouse_ping() -> dict:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        conn = PostgresHook(postgres_conn_id="finance_warehouse").get_conn()
        try:
            with conn.cursor() as cur:
                # Second layer only: the role's GRANTs are the real guarantee.
                cur.execute("SET TRANSACTION READ ONLY")
                cur.execute(
                    "SELECT count(*), max(transaction_date) FROM silver.transactions"
                )
                silver_rows, max_date = cur.fetchone()
            conn.rollback()  # nothing to keep; end the transaction explicitly
        finally:
            conn.close()
        # XCom values must be JSON-serialisable: no date objects.
        return {
            "silver_rows": silver_rows,
            "max_date": max_date.isoformat() if max_date else None,
        }

    pipeline_importable = BashOperator(
        task_id="pipeline_importable",
        bash_command="cd /opt/finance && python scripts/run_pipeline.py --help",
        do_xcom_push=False,  # stdout is help text, not data
    )

    @task
    def summary(hello: dict, ping: dict) -> None:
        print(
            f"hello_finance OK | started {hello['started_at']} | "
            f"silver.transactions rows={ping['silver_rows']} "
            f"max_date={ping['max_date']} | pipeline importable"
        )

    hello = say_hello()
    ping = warehouse_ping()
    hello >> [ping, pipeline_importable]  # fan-out
    done = summary(hello, ping)  # data edges: hello -> summary, ping -> summary
    pipeline_importable >> done  # ordering-only edge completes the fan-in


hello_finance()
