# ----------------- ИМПОРТЫ ----------------

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.hooks.base_hook import BaseHook
from airflow.operators.python_operator import PythonOperator

# ---------- ПЕРЕМЕННЫЕ/КОНСТАНТЫ ----------

DEFAULT_ARGS = {
    'owner': 'mgcrp',
    'depends_on_past': False,
    'start_date': datetime(2023, 11, 6),
    'email': None,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=120)
}

# ----------------- ФУНКЦИИ ----------------

def extract_purchases(calc_date, ti):
    # Небольшой учебный набор: большие данные через XCom передавать не стоит.
    purchases = [
        {'purchase_id': 1, 'product_price': 100, 'product_count': 2},
        {'purchase_id': 2, 'product_price': 250, 'product_count': 1},
        {'purchase_id': 3, 'product_price': 50, 'product_count': 3},
    ]

    # Явная запись значения в XCom с собственным ключом.
    ti.xcom_push(key='calc_date', value=calc_date)
    logging.info('Дата расчета: %s. Получено покупок: %s', calc_date, len(purchases))

    Variable.set(key="lol", value=calc_date)

    # PythonOperator автоматически запишет результат под ключом return_value.
    return purchases


def calculate_gmv(ti):
    # Без key используется return_value. task_ids указывает задачу-источник.
    # По умолчанию читаем XCom текущего запуска DAG.
    purchases = ti.xcom_pull(task_ids='extract_purchases')
    calc_date = ti.xcom_pull(task_ids='extract_purchases', key='calc_date')

    var = Variable.get("lol")

    sales_sum = sum(
        purchase['product_price'] * purchase['product_count']
        for purchase in purchases
    )
    logging.info('Дата расчета: %s. GMV: %s', calc_date, sales_sum)

    return {
        'calc_date': calc_date,
        'purchase_count': len(purchases),
        'sales_sum': sales_sum,
    }


def print_report(text):
    logging.info(text)


# ------------------- КОД ------------------

with DAG("mgcrp__demo_xcom",
         default_args=DEFAULT_ARGS,
         catchup=False,
         schedule_interval="*/5 * * * *",
         max_active_runs=1,
         concurrency=1) as dag:

    # 1 - Extract purchases and push XCom
    task1 = PythonOperator(
        python_callable=extract_purchases,
        dag=dag,
        task_id='extract_purchases',
        op_kwargs={
            'calc_date': '{{ execution_date.strftime("%Y%m%d") }}'
        }
    )

    # 2 - Pull XCom and calculate GMV
    task2 = PythonOperator(
        python_callable=calculate_gmv,
        dag=dag,
        task_id='calculate_gmv',
    )

    # 3 - Pull XCom in a Jinja template (op_kwargs is a templated field)
    task3 = PythonOperator(
        python_callable=print_report,
        dag=dag,
        task_id='print_report',
        op_kwargs={
            'text': (
                'Дата расчета: {{ ti.xcom_pull(task_ids="calculate_gmv")["calc_date"] }}. '
                'Покупок: {{ ti.xcom_pull(task_ids="calculate_gmv")["purchase_count"] }}. '
                'GMV: {{ ti.xcom_pull(task_ids="calculate_gmv")["sales_sum"] }}.'
            )
        },
        do_xcom_push=False,
    )

    task1 >> task2 >> task3
