from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta     
import pandas as pd 
import os
import numpy as np
import datetime as dt

def extract_transform():
    fact = pd.read_csv('/usr/local/airflow/include/fact_loan_payments_dirty.csv')
    fact_df = pd.DataFrame(fact)
# payment_id

    fact_df = fact_df.drop_duplicates(subset=['payment_id'], keep='first')
    print('data was uploded')  

# loan_status
    def clean_loan_status(column):
        return column.str.strip().str.lower()

    fact_df['loan_status'] = clean_loan_status(fact_df['loan_status'])

    loan_assitant = pd.DataFrame(pd.read_csv('/usr/local/airflow/include/fact_loan_applications_dirty.csv'))
    merged_df = (pd.merge(fact_df, loan_assitant[['loan_id', 'loan_type']], 
                      on='loan_id', how='left', 
                      suffixes=('', '_assistant'
                                )))

    merged_df['loan_type'] = clean_loan_status(merged_df['loan_type'])

    mode_by_type = merged_df.groupby("loan_type")["loan_status"].agg(
        lambda s: s.dropna().mode().iloc[0] if not s.dropna().empty else None
    )

    loan_type_for_fact = fact_df["loan_id"].map(
        merged_df.drop_duplicates("loan_id").set_index("loan_id")["loan_type"]
    )

    fact_df["loan_status"] = fact_df["loan_status"].fillna(
        loan_type_for_fact.map(mode_by_type)
    )

    fact_df["loan_status"] = fact_df["loan_status"].fillna(
        fact_df["loan_status"].mode()[0]
    )

    fact_df['loan_status'] = clean_loan_status(fact_df['loan_status']) 



    # remainig_balance


    Q1 = fact_df['remaining_balance'].quantile(0.25)
    Q3 = fact_df['remaining_balance'].quantile(0.75)
    IQR = Q3 - Q1

    lower_bound = Q1 - 1.5 * IQR
    upper_bound = Q3 + 1.5 * IQR


    fact_df.loc[fact_df['remaining_balance'] < lower_bound, 'remaining_balance'] = lower_bound
    fact_df.loc[fact_df['remaining_balance'] > upper_bound, 'remaining_balance'] = upper_bound

    fact_df['remaining_balance'] = fact_df['remaining_balance'].fillna(
        fact_df['remaining_balance'].mean()
    )

    fact_df['remaining_balance'].astype('int')

    # due_date

    parsed_due_date = pd.to_datetime(
        fact_df["due_date"], format="mixed", errors="coerce"
    )

    fact_df["due_date"] = parsed_due_date.dt.strftime("%Y-%m-%d")
    
    output_path2 = '/usr/local/airflow/include/cleaned_fact_loan_pay.csv'
    fact_df.to_csv(output_path2, index=False)
    
    print(f"Data cleaned and saved to {output_path2}")
    return output_path2


def load(**context):
    output_path3 = context['ti'].xcom_pull(task_ids='transform_task1')
    print(f"Loading data from {output_path3} to the next stage.")
    dim_customers = pd.read_csv(output_path3)
    
    project_id = "concise-perigee-513022-d7"      
    dataset_id = "nourdata"    
    table_name = "cleaned_fact_loan_pay"  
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
    dag_id='loan_pay_dag',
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