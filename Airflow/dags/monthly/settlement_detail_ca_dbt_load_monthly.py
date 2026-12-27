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
from datetime import date, datetime, timedelta
from operators.gpn.gpn_wrapper import DbtCloudRunJobOperatorGPNWrapper,BashOperatorGPNWrapper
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
equip_dataset = Dataset("mmmeqsq_equip_ca_dataset")
auth_dataset = Dataset("mmmausq_auth_ca_dataset")

environment_name = Variable.get("environment_name")
dbt_cloud_conn_id = Variable.get("dbt_cloud_conn_id")


load_batch_id = str(datetime.utcnow().strftime("%Y%m%d%H%M%S%f")[:17])
datalake_app_engine_url = Variable.get("datalake_app_engine_url")
FILENAME="outgoing_settlement_detail_ca."+load_batch_id+".txt"

with DAG(
    dag_id="settlement_detail_ca_dbt_load_monthly",
    schedule=(equip_dataset & auth_dataset),
    catchup=False,
    default_args=default_args,
    tags=['CA', 'LOTR', 'settlement', 'dbt']
) as dag:

    run_dbt_job = DbtCloudRunJobOperatorGPNWrapper(
        task_id="run_dbt_job",
        project_name="dbt_lotr",
        environment_name=environment_name,
        job_name="job_monthly_fee_detail_ca",
        dbt_cloud_conn_id=dbt_cloud_conn_id,
        check_interval=10,
        retries=0
    )


    update_conformed_iceberg_metadata=IcebergMetadataUpdateGPNWrapper(
        task_id="update_conformed_iceberg_metadata",
        bucket_name=Variable.get('iceberg_bucket'),
        metadata_folder="LOTR/CONFORMED/monthly_fee_detail_ca"
    )

    trigger_ca_outgoing_file_job = BashOperatorGPNWrapper(
        task_id='trigger_ca_outgoing_file_job',
        bash_command=f"""
        echo "triggering ubc_settlement_detail_ca_outgoing on datalake_composer"
        echo "Calling POST {datalake_app_engine_url} with filename={FILENAME} and jobbatchid={load_batch_id}"
        
        curl -s -X POST "{datalake_app_engine_url}" \
             --data-urlencode "filename={FILENAME}" \
             --data-urlencode "jobbatchid={load_batch_id}" \
             --data "automated=true"
             
        echo "ubc_settlement_detail_ca_outgoing triggered successfully on datalake_composer"
        """,
        trigger_rule='one_success'
    )


run_dbt_job >> update_conformed_iceberg_metadata >> trigger_ca_outgoing_file_job