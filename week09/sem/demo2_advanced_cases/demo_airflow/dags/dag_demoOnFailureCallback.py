# ----------------- ИМПОРТЫ ----------------

import os
import logging
from datetime import datetime, timedelta
from html import escape
from urllib.parse import urlsplit, urlunsplit

from airflow import DAG
from airflow.hooks.base_hook import BaseHook
from airflow.operators.python_operator import PythonOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.postgres.operators.postgres import PostgresOperator

# ---------- ПЕРЕМЕННЫЕ/КОНСТАНТЫ ----------

sql_script_1 = '''
    CREATE SCHEMA IF NOT EXISTS airflow;
'''

sql_script_2 = '''
    DROP TABLE IF EXISTS airflow.gmv_{calc_date};
'''

sql_script_3 = '''
    CREATE TABLE airflow.gmv_{calc_date} AS
    SELECT
        pu.store_id,
        pr.category_id,
        SUM(pi.product_price * pi.product_count) AS sales_sum
    FROM
        business.purchase_items pi
    JOIN
        business.products pr ON pi.product_id = pr.product_id
    JOIN
        business.purchases pu ON pi.purchase_id = pu.purchase_id
    GROUP BY
        pu.store_id,
        pr.category_id
    ;
'''

sql_sensor_1 = '''
    SELECT 1
    FROM business.purchases
    WHERE 1=1
        AND purchase_date >= '{calc_date}'
    LIMIT 1;
'''

# ----------------- ФУНКЦИИ ----------------

def send_msg_to_telegram(channel_id, text, parse_mode=None):
    import requests

    connection = BaseHook.get_connection('telegram_bot_token')
    method = connection.host + connection.password + "/sendMessage"

    data = {"chat_id": channel_id, "text": text}
    if parse_mode is not None:
        data["parse_mode"] = parse_mode
    response = requests.post(
        method,
        data=data,
        timeout=15,
    )
    result = response.json()
    if not response.ok or not result.get("ok"):
        # Не включаем URL запроса в исключение: он содержит токен бота.
        raise RuntimeError(
            "Telegram sendMessage failed (HTTP {}): {}".format(
                response.status_code, result.get("description", "Unknown error")
            )
        )
    logging.info("Telegram message sent successfully")


def task_fail_tg_alert(context):
    task_instance = context["task_instance"]
    exception = str(context.get("exception", ""))
    log_url = urlsplit(task_instance.log_url)
    # Telegram не принимает localhost в HTML-ссылках; используем loopback IP.
    if log_url.hostname == "localhost":
        netloc = "127.0.0.1"
        if log_url.port is not None:
            netloc += ":{}".format(log_url.port)
        log_url = log_url._replace(netloc=netloc)
    tg_msg = (
        "🚔🚔🚔\n"
        "<b>Task</b>: {task_id} [FAILED]\n"
        "<b>Dag</b>: {dag_id}\n"
        "<b>Owner</b>: @{owner}\n"
        '<b>Log URL</b>: <a href="{log_url}">Читать далее…</a>\n'
        "<b>Exception</b>: {exception}"
    ).format(
        task_id=escape(task_instance.task_id),
        dag_id=escape(task_instance.dag_id),
        owner=escape(context["dag"].owner),
        log_url=escape(urlunsplit(log_url), quote=True),
        exception=escape(exception[:1000]),
    )
    send_msg_to_telegram(channel_id="-4085444246", text=tg_msg, parse_mode="HTML")


# ------------------- КОД ------------------


DEFAULT_ARGS = {
    'owner': 'mgcrp',
    'depends_on_past': False,
    'start_date': datetime(2023, 11, 6),
    'email': None,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=120),
    'on_failure_callback': task_fail_tg_alert,
}

with DAG("mgcrp__demo_python_fail",
         default_args=DEFAULT_ARGS,
         catchup=False,
         schedule_interval="*/5 * * * *",
         max_active_runs=1,
         concurrency=1) as dag:
    
    # 1 - Create schema
    task1 = PostgresOperator(
        task_id="create_schema",
        postgres_conn_id="postgres_master",
        sql=sql_script_1,
    )

    # Check if there is a purchase with a given date
    sensor = SqlSensor(
        task_id="waiting_for_data",
        conn_id="postgres_master",
        sql=sql_sensor_1.format(calc_date='{{ execution_date.strftime("%Y%m%d") }}'),
        timeout=7200,
        poke_interval=600,
        mode='reschedule'
    )

    # 2 - drop table
    # task2 = PostgresOperator(
    #     task_id="drop_table",
    #     postgres_conn_id="postgres_master",
    #     sql=sql_script_2.format(calc_date='{{ execution_date.strftime("%Y%m%d") }}'),
    # )
    
    # 3 - create table
    task3 = PostgresOperator(
        task_id="perform_etl",
        postgres_conn_id="postgres_master",
        sql=sql_script_3.format(calc_date='{{ execution_date.strftime("%Y%m%d") }}'),
    )

    # 4 - Run python
    task4 = PythonOperator(
        python_callable=send_msg_to_telegram,
        dag=dag,
        task_id='send_telegram',
        op_kwargs={
            'channel_id': '-4085444246',
            'text': 'Процесс {{ dag.dag_id }} за дату {{ execution_date.strftime("%Y%m%d") }} отработал!'
        }
    )

    task1 >> sensor >> task3 >> task4
