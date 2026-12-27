import pandas as pd
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_DIR / "data" / "raw" / "olist"

csv_files = list(DATA_DIR.glob("*.csv"))

print("Total CSV files found:",len(csv_files))

print("\n========== DATA PROFILING STARTED ==========\n")

for file_path in csv_files:
    print("\n----------------------------------------")
    print("FILE NAME:", file_path.name)
    print("----------------------------------------")

    df = pd.read_csv(file_path, low_memory=False)

    print("Total Rows:" , df.shape[0])
    print("Total Cplumns:", df.shape[1])

    print("\nColumn Names:")
    print(df.columns.tolist())

    print("\nData Types:")
    print(df.dtypes)

    print("\nMissing Values:")
    print(df.isnull().sum())

    print("\nMissing Value Percentage:")
    print((df.isnull().mean() * 100).round(2))

print("\n========== DATA PROFILING COMPLETED ==========")

