from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta     
import pandas as pd 
import os
import numpy as np
import datetime as dt

def extract_transform():
    fact = pd.read_csv('/usr/local/airflow/include/dim_employees_dirty.csv')
    fact_df = pd.DataFrame(fact)

    # employee id

    fact_df['employee_id'].drop_duplicates()

    # full name 
    def clean(column) :
        return column.str.strip().str.title()
    fact_df['full_name'] = fact_df['full_name'].replace({r'[^0-9]':'','  ':' ','   ':''})
    fact_df['full_name'] = clean(fact_df['full_name']) 

    # salary 
    fact_df['salary'] = clean(fact_df['salary'])
    fact_df['Currency'] = (fact_df['salary'].
                        str.extract(r"([$€£¥]|EGP|USD|EUR|GBP)", expand=False)
                        .str.upper().fillna("EGP")
                        )
    fact_df['salary'] = fact_df['salary'].str.replace(r"[^0-9.]", "", regex=True)
    fact_df['salary'] = fact_df['salary'].astype('float')

    mean_as = fact_df.groupby('role')['salary'].mean()
    fact_df['salary'] = (fact_df['salary'].fillna(fact_df['role']
                                                .map(mean_as))
                                                .fillna(fact_df['salary'].mean())
                        )


    Q1 = fact_df['salary'].quantile(0.25)
    Q3 = fact_df['salary'].quantile(0.75)
    IQR = Q3 - Q1

    lower_bound = Q1 - 1.5 * IQR
    upper_bound = Q3 + 1.5 * IQR


    fact_df.loc[fact_df['salary'] < lower_bound, 'salary'] = lower_bound
    fact_df.loc[fact_df['salary'] > upper_bound, 'salary'] = upper_bound


    fact_df['salary'] = fact_df['salary'].astype('int')

    # role 
    fact_df['role'] = fact_df['role'].replace({r'[^0-9]':'','  ':' ','   ':''})
    fact_df['role'] = clean(fact_df['role'])


    # hire_date
    parsed_due_date = pd.to_datetime(
            fact_df["hire_date"], format="mixed", errors="coerce"
        )

    fact_df["hire_date"] = parsed_due_date.dt.strftime("%Y-%m-%d")
        


        
    output_path2 = '/usr/local/airflow/include/cleaned_employee.csv'
    fact_df.to_csv(output_path2, index=False)
    
    print(f"Data cleaned and saved to {output_path2}")
    return output_path2


def load(**context):
    output_path3 = context['ti'].xcom_pull(task_ids='transform_task1')
    print(f"Loading data from {output_path3} to the next stage.")
    dim_customers = pd.read_csv(output_path3)
    
    project_id = "concise-perigee-513022-d7"      
    dataset_id = "nourdata"    
    table_name = "cleaned_employee"  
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
    dag_id='empolyee_dag',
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