from datetime import datetime
from airflow.models import BaseOperator
from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook

class GvmCheckOperator(BaseOperator):
    template_fields = ("calc_date")

    def __init__(self, *, calc_date, min_gmv=1, conn_id="postgres_master", **kwargs):
        super().__init__(**kwargs)
        self.calc_date = calc_date
        self.min_gmv = min_gmv
        self.conn_id = conn_id

    def execute(self, context):
        day = self.calc_date
        hook = PostgresHook(postgres_conn_id=self.conn_id)
        row = hook.get_first(
            f"select coalesce(sum(sales_sum), 0) from airflow.gmv_{day}"
        )
        gmv = float(row[0])

        if gmv < self.min_gmv:
            raise AirflowException(f"gmv < min_gmv - {gmv} < {self.min_gmv}")

        return gmv