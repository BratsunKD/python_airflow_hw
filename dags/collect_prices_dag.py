from datetime import datetime, timedelta
import os
import time

import requests
from bs4 import BeautifulSoup
from sqlalchemy import Column, Integer, String, Float, Boolean, DateTime, create_engine
from sqlalchemy.orm import declarative_base, sessionmaker

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator


Base = declarative_base()


class PriceSample(Base):
    __tablename__ = "price_samples"

    id = Column(Integer, primary_key=True, autoincrement=True)
    ts = Column(DateTime, default=datetime.utcnow, nullable=False)
    source = Column(String(64), nullable=False)
    response_time_ms = Column(Float)
    error_flag = Column(Boolean, default=False, nullable=False)

    btc_usd_coingecko = Column(Float)
    btc_rub_coingecko = Column(Float)
    btc_eur_coingecko = Column(Float)

    usd_rub_cbr = Column(Float)
    btc_usd_coindesk = Column(Float)
    btc_rub_theoretical = Column(Float)

    bestchange_rate_btc_rub = Column(Float)
    bestchange_exchanger_name = Column(String(256))
    bestchange_reserve_rub = Column(Float)
    bestchange_min_amount_btc = Column(Float)


DATA_DB_CONN = os.environ.get("DATA_DB_CONN")
engine = create_engine(DATA_DB_CONN)
SessionLocal = sessionmaker(bind=engine)


def init_db():
    Base.metadata.create_all(engine)


def fetch_coingecko():
    url = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd,rub,eur"
    t0 = time.time()
    resp = requests.get(url, timeout=10)
    t1 = time.time()

    data = resp.json()
    btc = data["bitcoin"]

    with SessionLocal() as session:
        sample = PriceSample(
            ts=datetime.utcnow(),
            source="coingecko",
            response_time_ms=(t1 - t0) * 1000.0,
            error_flag=resp.status_code != 200,
            btc_usd_coingecko=float(btc.get("usd", 0.0)),
            btc_rub_coingecko=float(btc.get("rub", 0.0)),
            btc_eur_coingecko=float(btc.get("eur", 0.0)),
        )
        session.add(sample)
        session.commit()


def fetch_cbr_and_coindesk():
    cbr_url = "https://www.cbr-xml-daily.ru/daily_json.js"
    coingecko_url = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd"

    t0 = time.time()
    cbr_resp = requests.get(cbr_url, timeout=10)
    coingecko_resp = requests.get(coingecko_url, timeout=10)
    t1 = time.time()

    cbr_data = cbr_resp.json()
    btc_price_data = coingecko_resp.json()["bitcoin"]

    usd_rub = float(cbr_data["Valute"]["USD"]["Value"])
    btc_usd = float(btc_price_data.get("usd", 0.0))
    btc_rub = btc_usd * usd_rub

    with SessionLocal() as session:
        sample = PriceSample(
            ts=datetime.utcnow(),
            source="cbr_coindesk",
            response_time_ms=(t1 - t0) * 1000.0,
            error_flag=(cbr_resp.status_code != 200) or (coingecko_resp.status_code != 200),
            usd_rub_cbr=usd_rub,
            btc_usd_coindesk=btc_usd,
            btc_rub_theoretical=btc_rub,
        )
        session.add(sample)
        session.commit()


def fetch_bestchange():
    url = "https://www.bestchange.ru/bitcoin-to-cash-ruble-in-msk.html"
    t0 = time.time()
    resp = requests.get(url, timeout=10, verify=False, headers={"User-Agent": "Mozilla/5.0"})
    t1 = time.time()

    html = resp.text
    soup = BeautifulSoup(html, "html.parser")

    table = soup.find("table")
    first_row = None
    if table is not None:
        rows = table.find_all("tr")
        if len(rows) > 1:
            first_row = rows[1]

    rate = None
    exchanger_name = None
    reserve = None
    min_amount_btc = None

    if first_row is not None:
        cells = first_row.find_all("td")
        if len(cells) >= 4:
            try:
                exchanger_name = cells[0].get_text(strip=True)
                rate_text = cells[1].get_text(strip=True).split()[0].replace(" ", "").replace(",", ".")
                rate = float(rate_text)
            except Exception:
                rate = None
            try:
                reserve_text = cells[2].get_text(strip=True).split()[0].replace(" ", "").replace(",", ".")
                reserve = float(reserve_text)
            except Exception:
                reserve = None

    with SessionLocal() as session:
        sample = PriceSample(
            ts=datetime.utcnow(),
            source="bestchange",
            response_time_ms=(t1 - t0) * 1000.0,
            error_flag=resp.status_code != 200,
            bestchange_rate_btc_rub=rate,
            bestchange_exchanger_name=exchanger_name,
            bestchange_reserve_rub=reserve,
            bestchange_min_amount_btc=min_amount_btc,
        )
        session.add(sample)
        session.commit()


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 0,
}

with DAG(
    dag_id="collect_prices",
    start_date=datetime(2024, 1, 1),
    schedule_interval="*/3 * * * *",
    catchup=False,
    default_args=default_args,
    tags=["btc", "collect"],
) as dag:
    start = EmptyOperator(task_id="start_iteration")

    init_table = PythonOperator(
        task_id="init_price_table",
        python_callable=init_db,
    )

    coingecko_task = PythonOperator(
        task_id="fetch_coingecko",
        python_callable=fetch_coingecko,
    )

    cbr_coindesk_task = PythonOperator(
        task_id="fetch_cbr_and_coindesk",
        python_callable=fetch_cbr_and_coindesk,
    )

    bestchange_task = PythonOperator(
        task_id="fetch_bestchange",
        python_callable=fetch_bestchange,
    )

    start >> init_table >> [coingecko_task, cbr_coindesk_task, bestchange_task]


