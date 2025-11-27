from datetime import datetime, timedelta
import os
from pathlib import Path

import matplotlib.pyplot as plt
import polars as pl
import psycopg2

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowException


DATA_DB_CONN = os.environ.get("DATA_DB_CONN")


def run_error_analysis():
    now = datetime.utcnow()
    two_hours_ago = now - timedelta(hours=2)

    query = f"""
        SELECT *
        FROM price_samples
        WHERE ts >= '{two_hours_ago.isoformat()}'
        ORDER BY ts
    """

    with psycopg2.connect(DATA_DB_CONN.replace("postgresql+psycopg2", "postgresql")) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            rows = cur.fetchall()
            colnames = [d[0] for d in cur.description]

    df = pl.DataFrame(rows, schema=colnames, orient="row")

    base_dir = Path("/opt/airflow/output") / "errors"
    ts_dir = base_dir / now.strftime("%Y%m%d_%H%M%S")
    ts_dir.mkdir(parents=True, exist_ok=True)

    if df.height == 0:
        (ts_dir / "empty.txt").write_text("No data for the last 2 hours\n", encoding="utf-8")
        return

    total_errors = int(df["error_flag"].cast(pl.Int64).sum())

    df_errors = df.group_by("source").agg(
        [
            pl.col("error_flag").cast(pl.Int64).sum().alias("errors"),
            pl.col("response_time_ms").mean().alias("mean_response_ms"),
            pl.col("response_time_ms").max().alias("max_response_ms"),
        ]
    )
    df_errors.write_csv(ts_dir / "errors_summary_by_source.csv")

    plt.figure()
    for src in df["source"].unique().to_list():
        src_df = df.filter(pl.col("source") == src)
        plt.plot(src_df["ts"].to_list(), src_df["response_time_ms"].to_list(), label=src)
    plt.xticks(rotation=45, ha="right")
    plt.title("Response time by source (last 2 hours)")
    plt.xlabel("Time")
    plt.ylabel("Response time, ms")
    plt.tight_layout()
    plt.legend()
    plt.savefig(ts_dir / "response_time.png")
    plt.close()

    plt.figure()
    error_counts = df.group_by("source").agg(pl.col("error_flag").cast(pl.Int64).sum().alias("errors"))
    plt.bar(error_counts["source"].to_list(), error_counts["errors"].to_list())
    plt.title("Errors by source (last 2 hours)")
    plt.xlabel("Source")
    plt.ylabel("Errors")
    plt.tight_layout()
    plt.savefig(ts_dir / "errors_bar.png")
    plt.close()

    if total_errors > 10:
        (ts_dir / "stop_reason.txt").write_text(
            f"Total errors in last 2 hours = {total_errors} > 10. Failing DAG run.\n",
            encoding="utf-8",
        )
        raise AirflowException(f"Too many errors in last 2 hours: {total_errors}")


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 0,
}

with DAG(
    dag_id="two_hour_error_analysis",
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 */2 * * *",
    catchup=False,
    default_args=default_args,
    tags=["btc", "errors"],
) as dag:
    analyze_errors = PythonOperator(
        task_id="two_hour_error_analysis_task",
        python_callable=run_error_analysis,
    )


