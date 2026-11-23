from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
import numpy as np
import pandas as pd


def extract():
    fact = pd.read_csv("/usr/local/airflow/include/fact_loan_applications_dirty.csv")
    return fact


def transform(**context):
    fact_df = extract().copy()

    def clean_lower_strip(column):
        return column.astype("string").str.strip().str.lower()

    # 1. تنظيف approval_status و loan_type
    fact_df["approval_status"] = clean_lower_strip(fact_df["approval_status"])
    fact_df["approval_status"] = fact_df["approval_status"].fillna(
        fact_df["approval_status"].mode()[0]
    )

    fact_df["loan_type"] = clean_lower_strip(fact_df["loan_type"])
    fact_df["loan_type"] = fact_df["loan_type"].fillna(
        fact_df["loan_type"].mode()[0]
    )

    # 2. تنظيف loan_amount
    fact_df["loan_amount"] = pd.to_numeric(fact_df["loan_amount"], errors="coerce")
    mode_loan_amount = fact_df.loc[fact_df["loan_amount"] > 0, "loan_amount"].mode()[0]
    fact_df.loc[fact_df["loan_amount"] <= 0, "loan_amount"] = mode_loan_amount
    fact_df["loan_amount"] = fact_df["loan_amount"].fillna(mode_loan_amount)

    # 3. حذف عمود التاريخ القديم وتوليد تواريخ يومية مستمرة لسنة كاملة (2026)
    fact_df = fact_df.drop(columns=["application_date"], errors="ignore")
    rng = np.random.default_rng(42)
    daily_dates = pd.date_range(start="2026-01-01", end="2026-12-31", freq="D")

    month_weights = rng.uniform(0.75, 1.35, size=12)
    day_weights = np.array([
        month_weights[d.month - 1] * rng.uniform(0.8, 1.25)
        for d in daily_dates
    ])
    day_probs = day_weights / day_weights.sum()

    dates_dt = pd.Series(rng.choice(daily_dates, size=len(fact_df), p=day_probs), index=fact_df.index)

    # 4. إضافة تباين شهري ويومي على loan_amount حتى لا يتكرر نفس المجموع الشهري
    month_multiplier = {
        1: 1.18, 2: 0.92, 3: 1.12, 4: 0.96, 5: 0.85, 6: 1.08,
        7: 1.24, 8: 0.89, 9: 1.04, 10: 1.15, 11: 0.94, 12: 1.28
    }
    m_factor = dates_dt.dt.month.map(month_multiplier)
    d_jitter = rng.uniform(0.95, 1.05, size=len(fact_df))
    fact_df["loan_amount"] = (fact_df["loan_amount"] * m_factor * d_jitter).round(2)

    # حفظ التاريخ بصيغة YYYY-MM-DD
    fact_df["application_date"] = dates_dt.dt.strftime("%Y-%m-%d")

    # 5. أعمدة إضافية مفيدة للريبورت والداشبورد
    fact_df["is_approved"] = fact_df["approval_status"] == "approved"

    fact_df["loan_size_tier"] = np.select(
        [
            fact_df["loan_amount"] < 100000,
            fact_df["loan_amount"] < 300000,
        ],
        [
            "Small",
            "Medium",
        ],
        default="Large",
    )

    output_path = "/usr/local/airflow/include/cleaned_loans.parquet"
    fact_df.to_parquet(output_path, index=False)

    print(f"Data cleaned and saved to {output_path}")
    
    
    return output_path


def load(**context):
    output_path = context["ti"].xcom_pull(task_ids="transform_task")
    print(f"Loading data from {output_path} to the next stage.")
    df_clean = pd.read_parquet(output_path)

    project_id = "concise-perigee-513022-d7"
    dataset_id = "nourdata"
    table_name = "cleaned_loan_applications"
    table_full_id = f"{dataset_id}.{table_name}"

    key_path = "/usr/local/airflow/secrets/service_account.key.json"
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = key_path

    print(f"Uploading {len(df_clean)} rows to BigQuery table: {table_full_id} ...")

    df_clean.to_gbq(
        destination_table=table_full_id,
        project_id=project_id,
        if_exists="replace",
    )
default_args = {
    "owner": "nour",
    "retry_delay": timedelta(minutes=5),
    "retries": 3,
}

with DAG(
    dag_id="loan_application_dag",
    start_date=datetime(2026, 11, 14, 14, 0, 0),
    schedule="*/2 * * * *",
    catchup=False,
    default_args=default_args,
) as dag:
    
    transform_operator = PythonOperator(
        task_id="transform_task",
        python_callable=transform,
    )


    load_operator = PythonOperator(
        task_id="load_task",
        python_callable=load,
    )

    transform_operator >> load_operator
    