################################################################################
#
# Name        : settlement_detail_ca_dbt_load.py
# Application : LOTR
# Description : This DAG runs the dbt job for settlement_detail_ca
#               conformed table in Snowflake (LOTR.CONFORMED.SETTLEMENT_DETAIL_CA).
#               It is deployed on composer-dev-reporting.
#               Runs daily at 22:30 UTC on a cron schedule.
# Parameters  :
# History     :
# Date        Developer              Modification
# ==========  ================      =============================
# 03-04-2026  Shivprasad S          Created for SETTLEMENT_DETAIL_CA
################################################################################

from airflow import DAG
from pendulum import datetime
from operators.gpn.gpn_wrapper import DbtCloudRunJobOperatorGPNWrapper
from airflow.models import Variable
from operators.gpn.gpn_wrapper import IcebergMetadataUpdateGPNWrapper
from airflow.datasets import Dataset

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 4, 3),
    'email': ['airflow@example.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0
}
pay_dataset = Dataset("payment_advice_pay_ca_dataset")
deposit_dataset = Dataset("payment_advice_deposit_ca_dataset")
tran_dataset = Dataset("payment_advice_transaction_ca_dataset")
surcharge_fee_dataset = Dataset("ca_monetary_surcharge_assessment_fee_dataset")
settled_tran_dataset = Dataset("lotr_settled_transaction_ca_conformed_to_settlement_detail_ca_dbt_load_dataset")

environment_name = Variable.get("environment_name")
dbt_cloud_conn_id = Variable.get("dbt_cloud_conn_id")

with DAG(
    dag_id="settlement_detail_ca_dbt_load",
    schedule=(pay_dataset & deposit_dataset & tran_dataset & surcharge_fee_dataset & settled_tran_dataset),
    catchup=False,
    default_args=default_args,
    tags=['CA', 'LOTR', 'settlement', 'dbt']
) as dag:

    run_dbt_job = DbtCloudRunJobOperatorGPNWrapper(
        task_id="run_dbt_job",
        project_name="dbt_lotr",
        environment_name=environment_name,
        job_name="job_settlement_detail_ca",
        dbt_cloud_conn_id=dbt_cloud_conn_id,
        check_interval=10,
        retries=0,
        deferrable=True
    )


    update_conformed_iceberg_metadata=IcebergMetadataUpdateGPNWrapper(
        task_id="update_conformed_iceberg_metadata",
        bucket_name=Variable.get('iceberg_bucket'),
        metadata_folder="LOTR/CONFORMED/settlement_detail_ca"
    )
    

run_dbt_job >> update_conformed_iceberg_metadata