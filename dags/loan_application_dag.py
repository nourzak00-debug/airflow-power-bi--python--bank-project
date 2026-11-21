from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime , timedelta     
import pandas as pd 
import os 
def extract():
    fact = pd.read_csv('/usr/local/airflow/include/fact_loan_applications_dirty.csv')
    

    return fact
def  transform(**context):
    fact_df = pd.DataFrame(extract())

    def clean_lower_strip(column):
            return column.str.strip().str.lower()
        # cleaning the columns approval_status and loan_type
    fact_df['approval_status'] = clean_lower_strip(fact_df['approval_status'])
    fact_df['approval_status'] = fact_df['approval_status'].fillna(fact_df['approval_status'].mode()[0])

        # cleaning the columns loan_type
    fact_df['loan_type'] = clean_lower_strip(fact_df['loan_type'])
    fact_df['loan_type'] = fact_df['loan_type'].fillna(fact_df['loan_type'].mode()[0])

        # cleaning loan_amount column
    mode_loan_amount = fact_df.loc[fact_df['loan_amount'] > 0, 'loan_amount'].mode()[0]
    fact_df.loc[fact_df['loan_amount'] <= 0, 'loan_amount']= mode_loan_amount
    fact_df['loan_amount'] = fact_df['loan_amount'].fillna(fact_df['loan_amount'].mode()[0])

        # cleaning application_date column
    fact_df['application_date'] = fact_df['application_date'].str.replace('/', '-')
    fact_df['application_date'] = pd.to_datetime(fact_df['application_date'], format='mixed', errors='coerce')
    fact_df['application_date'] = fact_df['application_date'].dt.strftime('%Y-%m-%d')
    fact_df['application_date'] = fact_df['application_date'].fillna(fact_df['application_date'].mode()[0])

    output_path = '/usr/local/airflow/include/cleaned_loans.parquet'
    fact_df.to_parquet(output_path, index=False)
    
    print(f"Data cleaned and saved to {output_path}")
    
    
    return output_path


def load(**context):
    output_path = context['ti'].xcom_pull(task_ids='transform_task')
    print(f"Loading data from {output_path} to the next stage.")
    df_clean = pd.read_parquet(output_path)
    
    
    project_id = "concise-perigee-513022-d7"       
    dataset_id = "nourdata"    
    table_name = "cleaned_loan_applications"  
    table_full_id = f"{dataset_id}.{table_name}"
    
    # key path
    key_path = "/usr/local/airflow/secrets/service_account.key.json"
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = key_path
    
    print(f"Uploading {len(df_clean)} rows to BigQuery table: {table_full_id} ...")
    
    # load
    df_clean.to_gbq(
        destination_table=table_full_id,
        project_id=project_id,
        if_exists='replace',
    )


    


defult_args = {
    'owner': 'nour',
    'retry_delay': timedelta(minutes=5),
    'retries': 3
}

with DAG(
    dag_id='loan_application_dag',
    start_date=datetime(2026, 11, 14, 14, 0, 0),
    schedule='*/2 * * * *',  # الغي أي جدول زمني مؤقتاً
    catchup=False,
    default_args=defult_args
) as dag:
    
   
    

    transform_operator = PythonOperator(
        task_id='transform_task',
        python_callable=transform
    )


    load_operator = PythonOperator(
        task_id='load_task',
        python_callable=load
    )

    transform_operator >> load_operator