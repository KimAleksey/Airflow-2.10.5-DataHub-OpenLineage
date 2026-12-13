from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

with DAG(
    dag_id="openlineage_demo",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={"conn_id": "dwh"},
) as dag:

    def sql(task_id, query):
        return SQLExecuteQueryOperator(task_id=task_id, sql=query, split_statements=True)

    init = sql("init", """
        CREATE SCHEMA IF NOT EXISTS raw;
        CREATE SCHEMA IF NOT EXISTS dv;
        CREATE SCHEMA IF NOT EXISTS mart;
        CREATE TABLE IF NOT EXISTS raw.customers (customer_id int, name text);
        CREATE TABLE IF NOT EXISTS raw.orders (order_id int, customer_id int, amount numeric);
        CREATE TABLE IF NOT EXISTS dv.hub_customer (customer_hk text, customer_id int);
        CREATE TABLE IF NOT EXISTS dv.sat_customer (customer_hk text, name text);
        CREATE TABLE IF NOT EXISTS mart.customer_revenue (customer_id int, name text, revenue numeric);
        TRUNCATE raw.customers, raw.orders, dv.hub_customer, dv.sat_customer, mart.customer_revenue;
        INSERT INTO raw.customers VALUES (1, 'Anna'), (2, 'Boris');
        INSERT INTO raw.orders VALUES (10, 1, 100), (11, 1, 250), (12, 2, 70);
    """)

    hub = sql("load_hub_customer", """
        INSERT INTO dv.hub_customer (customer_hk, customer_id)
        SELECT md5(c.customer_id::text), c.customer_id FROM raw.customers c
    """)

    sat = sql("load_sat_customer", """
        INSERT INTO dv.sat_customer (customer_hk, name)
        SELECT md5(c.customer_id::text), c.name FROM raw.customers c
    """)

    mart = sql("load_customer_revenue", """
        INSERT INTO mart.customer_revenue (customer_id, name, revenue)
        SELECT h.customer_id, s.name, SUM(o.amount)
        FROM dv.hub_customer h
        JOIN dv.sat_customer s ON s.customer_hk = h.customer_hk
        JOIN raw.orders o ON o.customer_id = h.customer_id
        GROUP BY h.customer_id, s.name
    """)

    init >> [hub, sat] >> mart