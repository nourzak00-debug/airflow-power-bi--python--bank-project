import pandas as pd
import os
import numpy as np
import matplotlib.pyplot as plt
import datetime as dt

fact = pd.read_csv('D:/airastro/include/dim_employees_dirty.csv')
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
    

print(fact_df.head(50))