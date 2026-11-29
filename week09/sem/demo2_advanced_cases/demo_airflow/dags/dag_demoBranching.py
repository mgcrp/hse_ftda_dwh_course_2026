# ----------------- ИМПОРТЫ ----------------

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python_operator import BranchPythonOperator, PythonOperator

# ---------- ПЕРЕМЕННЫЕ/КОНСТАНТЫ ----------

GMV_THRESHOLD = 1000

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

def get_sales_sum(params):
    sales_sum = params['sales_sum']
    logging.info('GMV за период: %s', sales_sum)
    return sales_sum


def choose_check(ti):
    sales_sum = ti.xcom_pull(task_ids='get_sales_sum')

    # Возвращаем task_id выбранной ветки. Другую Airflow пометит skipped.
    if sales_sum >= GMV_THRESHOLD:
        logging.info('GMV >= %s: нужна дополнительная проверка', GMV_THRESHOLD)
        return 'extended_check'

    logging.info('GMV < %s: достаточно обычной проверки', GMV_THRESHOLD)
    return 'regular_check'


def print_message(text):
    logging.info(text)


# ------------------- КОД ------------------

with DAG("mgcrp__demo_branching",
         default_args=DEFAULT_ARGS,
         catchup=False,
         schedule_interval="*/5 * * * *",
         max_active_runs=1,
         concurrency=1,
         params={
             'sales_sum': Param(600, type='number', minimum=0)
         }) as dag:

    # 1 - Get sales sum
    task1 = PythonOperator(
        python_callable=get_sales_sum,
        dag=dag,
        task_id='get_sales_sum',
    )

    # 2 - Choose one of two branches
    branch = BranchPythonOperator(
        python_callable=choose_check,
        dag=dag,
        task_id='choose_check',
    )

    # 3 - Regular check (demo)
    task2 = PythonOperator(
        python_callable=print_message,
        dag=dag,
        task_id='regular_check',
        op_kwargs={
            'text': 'Обычная проверка: сверяем итоговую сумму продаж.'
        },
        do_xcom_push=False,
    )

    # 4 - Extended check (demo)
    task3 = PythonOperator(
        python_callable=print_message,
        dag=dag,
        task_id='extended_check',
        op_kwargs={
            'text': 'Дополнительная проверка: сверяем продажи по магазинам и категориям.'
        },
        do_xcom_push=False,
    )

    # 5 - Join branches
    task4 = PythonOperator(
        python_callable=print_message,
        dag=dag,
        task_id='finish',
        op_kwargs={
            'text': 'Выбранная проверка завершена. Продолжаем обработку продаж.'
        },
        # Одна ветка будет skipped. С all_success эта задача тоже пропустится.
        # Здесь нужна хотя бы одна успешная ветка и ни одной упавшей.
        trigger_rule='none_failed_min_one_success',
        do_xcom_push=False,
    )

    task1 >> branch >> [task2, task3] >> task4
