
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



run_dbt_job >> update_conformed_iceberg_metadata