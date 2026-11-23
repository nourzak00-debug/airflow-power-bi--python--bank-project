from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
import numpy as np
import pandas as pd


def extract_transform():
    fact = pd.read_csv("/usr/local/airflow/include/fact_loan_payments_dirty.csv")
    fact_df = fact.drop_duplicates(subset=["payment_id"], keep="first").copy()

    # 1. Clean loan_status and impute missing values by loan_type mode, then global mode
    def clean_loan_status(column):
        return column.astype("string").str.strip().str.lower()

    fact_df["loan_status"] = clean_loan_status(fact_df["loan_status"])

    loan_assistant = pd.read_csv("/usr/local/airflow/include/fact_loan_applications_dirty.csv")
    merged_df = pd.merge(
        fact_df,
        loan_assistant[["loan_id", "loan_type"]],
        on="loan_id",
        how="left",
        suffixes=("", "_assistant"),
    )
    merged_df["loan_type"] = clean_loan_status(merged_df["loan_type"])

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
    fact_df["loan_status"] = clean_loan_status(fact_df["loan_status"])

    # 2. Cap outliers with IQR and fill remaining nulls with mean
    fact_df["remaining_balance"] = pd.to_numeric(fact_df["remaining_balance"], errors="coerce")
    q1 = fact_df["remaining_balance"].quantile(0.25)
    q3 = fact_df["remaining_balance"].quantile(0.75)
    iqr = q3 - q1

    lower_bound = q1 - 1.5 * iqr
    upper_bound = q3 + 1.5 * iqr

    fact_df.loc[fact_df["remaining_balance"] < lower_bound, "remaining_balance"] = lower_bound
    fact_df.loc[fact_df["remaining_balance"] > upper_bound, "remaining_balance"] = upper_bound
    fact_df["remaining_balance"] = fact_df["remaining_balance"].fillna(
        fact_df["remaining_balance"].mean()
    )

    # 3. Drop legacy due_date and generate continuous daily dates across 2026
    fact_df = fact_df.drop(columns=["due_date"], errors="ignore")
    rng = np.random.default_rng(42)
    daily_dates = pd.date_range(start="2026-01-01", end="2026-12-31", freq="D")

    month_weights = rng.uniform(0.75, 1.35, size=12)
    day_weights = np.array([
        month_weights[d.month - 1] * rng.uniform(0.8, 1.25)
        for d in daily_dates
    ])
    day_probs = day_weights / day_weights.sum()

    dates_dt = pd.Series(
        rng.choice(daily_dates, size=len(fact_df), p=day_probs),
        index=fact_df.index,
    )

    # 4. Apply monthly/daily variation and clip negative remaining_balance at 0
    pay_month_multiplier = {
        1: 0.91, 2: 1.14, 3: 0.88, 4: 1.09, 5: 1.21, 6: 0.95,
        7: 0.86, 8: 1.17, 9: 1.03, 10: 0.93, 11: 1.19, 12: 0.97,
    }
    p_factor = dates_dt.dt.month.map(pay_month_multiplier)
    p_jitter = rng.uniform(0.95, 1.05, size=len(fact_df))
    fact_df["remaining_balance"] = (
        (fact_df["remaining_balance"] * p_factor * p_jitter)
        .clip(lower=0)
        .round()
        .astype(int)
    )

    fact_df["due_date"] = dates_dt.dt.strftime("%Y-%m-%d")

    # 5. Add boolean reporting flags for dashboard filtering and KPIs
    fact_df["is_defaulted_or_late"] = fact_df["loan_status"].isin(["defaulted", "late"])
    fact_df["has_remaining_balance"] = fact_df["remaining_balance"] > 0

    output_path2 = "/usr/local/airflow/include/cleaned_fact_loan_pay.csv"
    fact_df.to_csv(output_path2, index=False)

    print(f"Data cleaned and saved to {output_path2}")
    return output_path2


def load(**context):
    output_path3 = context["ti"].xcom_pull(task_ids="transform_task1")
    print(f"Loading data from {output_path3} to the next stage.")
    df_clean = pd.read_csv(output_path3)

    project_id = "concise-perigee-513022-d7"
    dataset_id = "nourdata"
    table_name = "cleaned_fact_loan_pay"
    table_full_id = f"{dataset_id}.{table_name}"

    # Configure Google Cloud credentials for BigQuery upload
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
    dag_id="loan_pay_dag",
    start_date=datetime(2026, 11, 14, 14, 0, 0),
    schedule="*/2 * * * *",
    catchup=False,
    default_args=default_args,
) as dag:

    transform_operator = PythonOperator(
        task_id="transform_task1",
        python_callable=extract_transform,
    )

    load_operator = PythonOperator(
        task_id="load_task1",
        python_callable=load,
    )

    transform_operator >> load_operator