from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import logging

logger = logging.getLogger(__name__)

def on_failure(context):
    task_id = context['task_instance'].task_id
    dag_id = context['dag'].dag_id
    execution_date = context['execution_date']
    logger.error(f"Task Failed | DAG: {dag_id} | Task: {task_id} | Execution: {execution_date}")
    # Add custom alerting logic here (Slack, PagerDuty, email, etc.)

def on_success(context):
    task_id = context['task_instance'].task_id
    logger.info(f"Task Success: {task_id}")

def validate_pipeline_health(**context):
    """Custom health check before pipeline execution"""
    logger.info("Running pre-flight validation checks...")
    # Add custom validation logic (check S3 source files, DB connectivity, etc.)
    return True

default_args = {
    'owner': 'saitejas',
    'retries': 2,
    'retry_delay': timedelta(minutes=3),
    'start_date': datetime(2026, 6, 1),
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'on_failure_callback': on_failure,
    'on_success_callback': on_success,
}

dag = DAG(
    'ridesharing_medallion_pipeline',
    default_args=default_args,
    description='End-to-end ridesharing data pipeline with Medallion Architecture',
    schedule='0 2 * * *',  # Run daily at 2 AM
    catchup=False,
    max_active_runs=1,
    tags=['ridesharing', 'medallion', 'etl', 'production'],
)

# Configuration for Databricks jobs
databricks_conn_id = 'databricks_default'
notebook_base_path = '/Workspace/Ridesharing/'

# Common notebook task parameters
common_notebook_params = {
    'existing_cluster_id': '{{ var.value.databricks_cluster_id }}',
    'databricks_conn_id': databricks_conn_id,
}

# Pre-flight validation
health_check = PythonOperator(
    task_id='pipeline_health_check',
    python_callable=validate_pipeline_health,
    dag=dag,
)

# Bronze Layer: Raw data ingestion
bronze_task = DatabricksSubmitRunOperator(
    task_id='bronze_layer_ingestion',
    notebook_task={
        'notebook_path': f'{notebook_base_path}Bronze_layer',
        'base_parameters': {
            'execution_date': '{{ ds }}',
            'environment': 'production'
        }
    },
    **common_notebook_params,
    dag=dag,
)

# Silver Layer: Data cleaning and transformation
silver_task = DatabricksSubmitRunOperator(
    task_id='silver_layer_transformation',
    notebook_task={
        'notebook_path': f'{notebook_base_path}Silver_layer',
        'base_parameters': {
            'execution_date': '{{ ds }}',
            'source_table': 'bronze_ridesharing'
        }
    },
    **common_notebook_params,
    dag=dag,
)

# Validation Layer: Quality checks
validation_task = DatabricksSubmitRunOperator(
    task_id='validation_quality_gates',
    notebook_task={
        'notebook_path': f'{notebook_base_path}Validation',
        'base_parameters': {
            'execution_date': '{{ ds }}',
            'fail_on_error': 'true'
        }
    },
    **common_notebook_params,
    dag=dag,
)

# Gold Layer: Business aggregations
gold_task = DatabricksSubmitRunOperator(
    task_id='gold_layer_aggregations',
    notebook_task={
        'notebook_path': f'{notebook_base_path}Gold_layer',
        'base_parameters': {
            'execution_date': '{{ ds }}',
            'materialization_mode': 'overwrite'
        }
    },
    **common_notebook_params,
    dag=dag,
)

# Pipeline orchestration with health check
health_check >> bronze_task >> silver_task >> validation_task >> gold_task