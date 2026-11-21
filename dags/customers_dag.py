from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta     
import pandas as pd 
import os
import numpy as np


def extract_transform():
    customers = pd.read_csv('/usr/local/airflow/include/dim_customers_banking_dirty.csv')
    df_customers = pd.DataFrame(customers)
    df_customers = df_customers.drop_duplicates(subset=['customer_id'], keep='first')
    # name helper function
    def clean_lower_strip(column):
        return column.str.replace('  ', ' ').str.strip().str.lower()

    df_customers['full_name'] = clean_lower_strip(df_customers['full_name'])

    # phone
    df_customers['phone'] = df_customers['phone'].astype(str)

    def clean_phone(column):
        if column.startswith('20'):
            return column.replace('20', '0')
        elif column.startswith('+20'):
            return column.replace('+20', '0')
        else:
            return '0' + column

    df_customers['phone'] = df_customers['phone'].astype(str).apply(clean_phone)

    # credit_score
    df_customers['credit_score'] = (
        df_customers['credit_score']
        .astype(float)
        .fillna(df_customers['credit_score'].mode()[0])
        .abs()
    )

    # monthly income
    df_customers['monthly_income'] = (
        df_customers['monthly_income']
        .astype(str)
        .replace({r'\$': '', 'EGP': '', ',': '', '-': '', ' ': ''}, regex=True)
    )

    df_customers['monthly_income'] = pd.to_numeric(df_customers['monthly_income'], errors='coerce')
    mean_income = df_customers['monthly_income'].mean()
    df_customers['monthly_income'] = df_customers['monthly_income'].fillna(mean_income)

    # city 
    df_customers['city'] = (
        df_customers['city']
        .fillna(df_customers['city'].mode()[0])
        .str.strip()
        .str.lower()
        .replace({'alex': 'alexandria'}, regex=False)
    )
    
    output_path1 = '/usr/local/airflow/include/cleaned_dim_customer.csv'
    df_customers.to_csv(output_path1, index=False) # يفضل دايماً تحط index=False عشان ميحفظش عمود أرقام صفوف زيادة
    
    print(f"Data cleaned and saved to {output_path1}")
    return output_path1


def load(**context):
    output_path2 = context['ti'].xcom_pull(task_ids='transform_task1')
    print(f"Loading data from {output_path2} to the next stage.")
    dim_customers = pd.read_csv(output_path2)
    
    project_id = "concise-perigee-513022-d7"      
    dataset_id = "nourdata"    
    table_name = "cleaned_dim_customers"  
    table_full_id = f"{dataset_id}.{table_name}"
    
    # key path
    key_path = "/usr/local/airflow/secrets/service_account.key.json"
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = key_path
    
    print(f"Uploading {len(dim_customers)} rows to BigQuery table: {table_full_id} ...")
    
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
    dag_id='customers_dag',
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