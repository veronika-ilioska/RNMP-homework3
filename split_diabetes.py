import os
import pandas as pd
from sklearn.model_selection import train_test_split

df = pd.read_csv("data/diabetes_binary_health_indicators_BRFSS2015.csv")

df.insert(0, "record_id", range(1, len(df) + 1))

offline, online = train_test_split(
    df,
    test_size=0.2,
    stratify=df["Diabetes_binary"]
)

os.makedirs("data", exist_ok=True)

offline.to_csv("data/offline.csv", index=False)
online.to_csv("data/online.csv", index=False)

print("Offline:", offline.shape)
print("Online:", online.shape)