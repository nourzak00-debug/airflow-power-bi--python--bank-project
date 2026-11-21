from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta     
import pandas as pd 
import os
import numpy as np
import datetime as dt

def extract_transform():
    fact = pd.read_csv('/usr/local/airflow/include/dim_branches_dirty.csv')
    fact_df = pd.DataFrame(fact)

    def clean (column) :
        return column.str.strip().str.lower()


    fact_df['branch_name'] = clean(fact_df['branch_name'])

    fact_df['city'] = clean(fact_df['city']).replace('alex','alexandria')


    
    output_path2 = '/usr/local/airflow/include/cleaned_branch.csv'
    fact_df.to_csv(output_path2, index=False)
    
    print(f"Data cleaned and saved to {output_path2}")
    return output_path2


def load(**context):
    output_path3 = context['ti'].xcom_pull(task_ids='transform_task1')
    print(f"Loading data from {output_path3} to the next stage.")
    dim_customers = pd.read_csv(output_path3)
    
    project_id = "concise-perigee-513022-d7"      
    dataset_id = "nourdata"    
    table_name = "cleaned_branch"  
    table_full_id = f"{dataset_id}.{table_name}"
    
    # key path
    key_path = "/usr/local/airflow/secrets/service_account.key.json"
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = key_path
    
    print(f"Uploading {len(table_name)} rows to BigQuery table: {table_full_id} ...")
    
    # load to BigQuery
    dim_customers.to_gbq(
        destination_table=table_full_id,
        project_id=project_id,
        if_exists='replace',
    )


default_args = {
    'owner': 'nour',
    'retry_delay': timedelta(minutes=5),
    'retries': 3
}

with DAG(
    dag_id='branch_dag',
    start_date=datetime(2026, 11, 14, 14, 0, 0),
    schedule='*/2 * * * *',  
    catchup=False,
    default_args=default_args
) as dag:
    
    transform_operator = PythonOperator(
        task_id='transform_task1',
        python_callable=extract_transform
    )

    load_operator = PythonOperator(
        task_id='load_task1',
        python_callable=load
    )

    transform_operator >> load_operator