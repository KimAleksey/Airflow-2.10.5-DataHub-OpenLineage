from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from openlineage.client.event_v2 import Dataset
from openlineage.client.facet_v2 import column_lineage_dataset as cl

NS = "postgres://postgres:5432"
SRC = "dwh.raw.orders"
DST = "dwh.mart.order_totals"


def column(*fields):
    return cl.Fields(inputFields=[cl.InputField(namespace=NS, name=SRC, field=f) for f in fields])


def build_totals():
    PostgresHook(postgres_conn_id="dwh").run("""
        CREATE SCHEMA IF NOT EXISTS mart;
        DROP TABLE IF EXISTS mart.order_totals;
        CREATE TABLE mart.order_totals AS
        SELECT customer_id, SUM(amount) AS total FROM raw.orders GROUP BY customer_id;
    """)


with DAG("openlineage_manual", start_date=datetime(2026, 1, 1), schedule=None, catchup=False):
    PythonOperator(
        task_id="build_order_totals",
        python_callable=build_totals,
        inlets=[Dataset(namespace=NS, name=SRC)],
        outlets=[
            Dataset(
                namespace=NS,
                name=DST,
                facets={
                    "columnLineage": cl.ColumnLineageDatasetFacet(
                        fields={
                            "customer_id": column("customer_id"),
                            "total": column("amount"),
                        }
                    )
                },
            )
        ],
    )
