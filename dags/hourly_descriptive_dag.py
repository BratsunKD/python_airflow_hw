from datetime import datetime, timedelta
import os
from pathlib import Path

import matplotlib.pyplot as plt
import polars as pl
import psycopg2

from airflow import DAG
from airflow.operators.python import PythonOperator


DATA_DB_CONN = os.environ.get("DATA_DB_CONN")


def run_hourly_descriptive():
    now = datetime.utcnow()
    one_hour_ago = now - timedelta(hours=1)

    query = f"""
        SELECT *
        FROM price_samples
        WHERE ts >= '{one_hour_ago.isoformat()}'
        ORDER BY ts
    """

    # Простое чтение через psycopg2 без дополнительных зависимостей
    with psycopg2.connect(DATA_DB_CONN.replace("postgresql+psycopg2", "postgresql")) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            rows = cur.fetchall()
            colnames = [d[0] for d in cur.description]

    df = pl.DataFrame(rows, schema=colnames, orient="row")

    base_dir = Path("/opt/airflow/output") / "descriptive"
    ts_dir = base_dir / now.strftime("%Y%m%d_%H%M%S")
    ts_dir.mkdir(parents=True, exist_ok=True)

    if df.height == 0:
        (ts_dir / "empty.txt").write_text("No data for the last hour\n", encoding="utf-8")
        return

    summary = df.describe()
    summary.write_csv(ts_dir / "summary.csv")

    numeric_cols = [c for c, dt in zip(df.columns, df.dtypes) if dt.is_numeric()]

    for col in numeric_cols:
        series = df[col].drop_nulls()
        if series.len() == 0:
            continue
        values = series.to_list()
        plt.figure()
        plt.hist(values, bins=30)
        plt.title(f"Distribution of {col}")
        plt.xlabel(col)
        plt.ylabel("Frequency")
        plt.tight_layout()
        plt.savefig(ts_dir / f"{col}_hist.png")
        plt.close()


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 0,
}

with DAG(
    dag_id="hourly_descriptive",
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 * * * *",
    catchup=False,
    default_args=default_args,
    tags=["btc", "analysis"],
) as dag:
    analyze = PythonOperator(
        task_id="hourly_descriptive_stats",
        python_callable=run_hourly_descriptive,
    )


