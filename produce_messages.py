import json
import time
import pandas as pd
from kafka import KafkaProducer

import random


producer = KafkaProducer(bootstrap_servers='localhost:9092', security_protocol="PLAINTEXT")
df = pd.read_csv('./data/online.csv')
feature_cols = df.columns[1:]
data_without_target = df.drop("Diabetes_binary", axis=1)

for index, row in data_without_target.iterrows():
    record = {}

    for col in feature_cols:
        record[col] = float(row[col])
    record['timestamp'] = int(time.time() * 1000)
    record['patient_id'] = f"patient_{index}"
    print(record)
    producer.send(
        topic="health_data",
        value=json.dumps(record).encode("utf-8")
    )
    time.sleep(random.randint(400, 800) / 1000.0)
