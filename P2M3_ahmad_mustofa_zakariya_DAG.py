'''
=================================================
Milestone 3

Nama  : Ahmad Mustofa Zakariya
Batch : FTDS-052-RMT

This program is designed to automate the ETL (Extract, Transform, Load) process from PostgreSQL to Elasticsearch. The project utilizes a dataset focused on customer transaction behavior within an E-commerce platform. As a Data Analyst at Shopee, I developed this report to analyze customer characteristics and purchasing patterns, specifically looking at how they are influenced by discounts and membership tiers.

Beyond just identifying patterns, this report provides actionable marketing recommendations for the marketing department to help improve customer retention and increase purchasing power. The primary tools used in this project include Docker, Apache Airflow, Elasticsearch, and Kibana for data visualization.

=================================================
'''
from airflow import DAG
from airflow.operators.python import PythonOperator
from elasticsearch import Elasticsearch, helpers

import datetime as dt
from datetime import timedelta

import pandas as pd
import psycopg2

def extractPostgre():
    """
    This function establishes a connection to the PostgreSQL database and executes a SQL query (SELECT * FROM table_m3) to load the data into a DataFrame variable (df). Subsequently, the data is converted to a CSV format for data cleaning purposes and saved as staging.csv within the DAGs folder inside the container.
    """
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

    df = pd.read_sql("SELECT * FROM table_m3", connection) #Read all of the data from table_m3 using SQL
    print(df.head(5))
    df.to_csv('/opt/airflow/dags/staging.csv', index=False) #Change it into csv file named staging.csv save it on dags folder within container
    print('saved to staging.csv')

def cleanData():
    """
    This function is responsible for cleaning the data from the staging.csv file extracted from Postgres. It performs column normalization by converting names to lowercase and replacing spaces with underscores (_), while also applying .strip() to remove leading and trailing whitespaces from strings. Following normalization, the function removes missing values and duplicate records. Once cleaned, the dataset is saved as P2M3_ahmad_mustofa_zakariya_data_clean.csv within the DAGs folder inside the container.
    """
    df = pd.read_csv('/opt/airflow/dags/staging.csv') #Read staging.csv obtained from Postgres then store it into df variable
    print(df.head(5))
    df.columns = df.columns.str.lower().str.replace(" ", "_").str.strip() #Columns name normalization
    print(df.columns)
    df = df.dropna() # Remove rows with missing values
    df = df.drop_duplicates() # Remove duplicate rows
    df.to_csv('/opt/airflow/dags/P2M3_ahmad_mustofa_zakariya_data_clean.csv', index=False)
    print('saved to P2M3_ahmad_mustofa_zakariya_data_clean.csv')

def postToElasticsearch():
    """
    This function aims to read the cleaned file, establish a connection with Elasticsearch, and ingest the data into an index using the bulk method with the help of a helper function. 
    """
    df = pd.read_csv('/opt/airflow/dags/P2M3_ahmad_mustofa_zakariya_data_clean.csv')#Read cleaned data first
    
    #Connect to Elasticsearch
    es = Elasticsearch("http://elasticsearch:9200")
    es.ping() #Check the connection using ping
    
    #Create action needed for bulk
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

#Set default arguments    
default_args = {
    'owner': 'zaki',
    'start_date': dt.datetime(2024, 11, 1) - dt.timedelta(hours=7), #Set start date as 1 November 2024 GMT +7
    'retries': 1,
    'retry_delay': dt.timedelta(minutes=0.5),
}    
    
with DAG('postgre_etl', 
         default_args=default_args, 
         schedule_interval='10,20,30 9 * * 6', # cron for schedule interval
         catchup = False) as dag:
    
    # tasks
    extract_postgre = PythonOperator(task_id = 'extract',
                                     python_callable = extractPostgre)
    transform_load = PythonOperator(task_id = 'transform_load',
                                     python_callable = cleanData)
    post_to_elasticsearch = PythonOperator(task_id = 'post_to_elasticsearch',
                                           python_callable= postToElasticsearch)

    
#DAG dependency: extract -> clean -> post to elasticsearch
extract_postgre >> transform_load >> post_to_elasticsearch