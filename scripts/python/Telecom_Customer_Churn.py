#%%
import pandas as pd
import numpy as np

df = pd.read_csv("data/Telecom Customers Churn.csv") 

report_df = pd.DataFrame()

report_df["Data Type"] = df.dtypes
report_df["Null Count"] = df.isnull().sum()
report_df["Null %"] = round((df.isnull().sum() / len(df)) * 100, 2)
report_df["Distinct Count"] = df.nunique()
report_df["Min Value"] = df.min(numeric_only=True)
report_df["Max Value"] = df.max(numeric_only=True)
report_df
# %%
total_charges_numeric = pd.to_numeric(df['TotalCharges'], errors='coerce')

# %%
