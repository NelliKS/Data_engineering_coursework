#Import libraries
from google.cloud import bigquery
from airflow.operators.python_operator import PythonOperator
from airflow.contrib.operators.bigquery_check_operator import BigQueryCheckOperator
import pandas as pd
from google.oauth2 import service_account
from numpy import abs as np_abs
from airflow import DAG
import datetime as dt

#Define arguments
default_args = {
    'retries': 2,
    'retry_delay': dt.timedelta(minutes=1),
    'email_on_retry': False,
    'email_on_failure': False,
}

dag = DAG(
    'ga4_daily_tables',  # Name that appears in Airflow
    default_args=default_args,
    start_date=dt.datetime(2024, 2, 1),
    schedule_interval=dt.timedelta(days=1),
    catchup=False
)

#Define a function which includes the entire ETL process
def run_etl(ds=None):

    #######  EXCTRACT############
    credentials = service_account.Credentials.from_service_account_file(
        '/opt/airflow/dags/example_placeholder.json')

    projectid = "placeholder id for github"  # replace with real id
    sql = '''
   SELECT 
    user_pseudo_id, 
    COUNT(event_name) AS total_events,
    SUM(ecommerce.purchase_revenue_in_usd) AS total_revenue,
    device.category,
    device.operating_system,
    geo.country,
    traffic_source.medium
    FROM `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_*`
    WHERE _TABLE_SUFFIX BETWEEN '20210115' AND '20210120'
  GROUP BY user_pseudo_id, geo.country, device.category, traffic_source.medium, device.operating_system 
    '''
    df_raw = pd.read_gbq(sql, projectid, credentials=credentials)
 

    ############    LOAD   ######################
    df_raw.to_gbq('GA4_daily_tables.daily_table_202101',
                 project_id='placeholder_id', if_exists='replace')


# BigQueryCheckOperator check that the SQL inside returns a single row
# This case basically that the data exists
t1 = BigQueryCheckOperator(
    task_id="check_bigquery",  # Appears in Airflow
    sql="""
    SELECT COUNT(*) FROM `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_20210115` 
    """,
    use_legacy_sql=False,
    dag=dag,
    gcp_conn_id="gcp_bq_con"  # Authentication
)

# Call function run_etl
t2 = PythonOperator(
    task_id="run_etl",  # Appears in Airflow
    python_callable=run_etl,
    dag=dag
)

t1 >> t2  # task 1 needs to be completed before task 2
