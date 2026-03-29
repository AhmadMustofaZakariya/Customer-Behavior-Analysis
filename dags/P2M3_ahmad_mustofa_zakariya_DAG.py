from airflow import DAG
from airflow.operators.python import PythonOperator
from elasticsearch import Elasticsearch, helpers

import datetime as dt
from datetime import timedelta

import pandas as pd
import psycopg2

def extractPostgre():
    db_user = "airflow"
    db_password = "airflow"
    db_host = "postgres"
    db_port = "5432"
    db_name = "postgres"

    connection = psycopg2.connect(
        user=db_user,
        password=db_password,
        host=db_host,
        port=db_port,
        database=db_name
    )

    df = pd.read_sql("SELECT * FROM table_m3", connection)
    print(df.head(5))
    df.to_csv('/opt/airflow/dags/staging.csv', index=False)
    print('saved to staging.csv')

def cleanData():
    df = pd.read_csv('/opt/airflow/dags/staging.csv')
    print(df.head(5))
    df.columns = df.columns.str.lower().str.replace(" ", "_").str.strip()
    print(df.columns)
    df = df.dropna()
    df = df.drop_duplicates()
    df.to_csv('/opt/airflow/dags/P2M3_ahmad_mustofa_zakariya_data_clean.csv', index=False)
    print('saved to P2M3_ahmad_mustofa_zakariya_data_clean.csv')

def postToElasticsearch():
    # baca file clean
    df = pd.read_csv('/opt/airflow/dags/P2M3_ahmad_mustofa_zakariya_data_clean.csv')
    
    # koneksi ke Elasticsearch
    es = Elasticsearch("http://elasticsearch:9200")
    es.ping()
    
    actions = [
        {
            "_index": "customer_behavior",
            "_id": row['customer_id'],
            "_source": row.to_dict()
        }
        for i, row in df.iterrows()
    ]
    
    helpers.bulk(es, actions)
    print(f"Successfully posted {len(df)} documents to Elasticsearch")   
    
default_args = {
    'owner': 'zaki',
    'start_date': dt.datetime(2024, 11, 1) - dt.timedelta(hours=7),
    'retries': 1,
    'retry_delay': dt.timedelta(minutes=0.5),
}    
    
with DAG('postgre_etl', 
         default_args=default_args, 
         schedule_interval='10,20,30 9 * * 6', # cron
         catchup = False) as dag:
    
    # tasks
    extract_postgre = PythonOperator(task_id = 'extract',
                                     python_callable = extractPostgre)
    transform_load = PythonOperator(task_id = 'transform_load',
                                     python_callable = cleanData)
    post_to_elasticsearch = PythonOperator(task_id = 'post_to_elasticsearch',
                                           python_callable= postToElasticsearch)

    
# dependency
extract_postgre >> transform_load >> post_to_elasticsearch