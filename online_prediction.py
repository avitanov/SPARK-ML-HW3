import findspark
findspark.init()
from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegressionModel
import pandas as pd
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, DoubleType, StringType, LongType
import os

os.environ["PYSPARK_SUBMIT_ARGS"] = (
    "--packages "
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,"
    "org.apache.spark:spark-token-provider-kafka-0-10_2.12:3.5.7 "
    "pyspark-shell"
)

spark = SparkSession.builder \
    .appName("DiabetesOffline") \
    .getOrCreate()

assembler_path = "./assembler"
model_path="./models"
assembler = VectorAssembler.load(assembler_path)
model = LogisticRegressionModel.load(model_path)


schema = StructType([
    StructField("HighBP", DoubleType(), True),
    StructField("HighChol", DoubleType(), True),
    StructField("CholCheck", DoubleType(), True),
    StructField("BMI", DoubleType(), True),
    StructField("Smoker", DoubleType(), True),
    StructField("Stroke", DoubleType(), True),
    StructField("HeartDiseaseorAttack", DoubleType(), True),
    StructField("PhysActivity", DoubleType(), True),
    StructField("Fruits", DoubleType(), True),
    StructField("Veggies", DoubleType(), True),
    StructField("HvyAlcoholConsump", DoubleType(), True),
    StructField("AnyHealthcare", DoubleType(), True),
    StructField("NoDocbcCost", DoubleType(), True),
    StructField("GenHlth", DoubleType(), True),
    StructField("MentHlth", DoubleType(), True),
    StructField("PhysHlth", DoubleType(), True),
    StructField("DiffWalk", DoubleType(), True),
    StructField("Sex", DoubleType(), True),
    StructField("Age", DoubleType(), True),
    StructField("Education", DoubleType(), True),
    StructField("Income", DoubleType(), True),
    StructField("timestamp", LongType(), True),
    StructField("patient_id", StringType(), True),
])
def process(df_stream,batch_id):
    df_parsed = (
        df_stream
        .select(F.from_json(F.col("value").cast("string"), schema).alias("data"))
        .select("data.*")
    )
    df_features = assembler.transform(df_parsed)
    df_predictions = model.transform(df_features)
    feature_cols = assembler.getInputCols()
    output_cols = ["patient_id", "timestamp"] + feature_cols + ["prediction"]
    df_output = df_predictions.select(*output_cols)
    df_kafka_output = df_output.select(
        F.col("patient_id").cast("string").alias("key"),
        F.to_json(F.struct(*[F.col(c) for c in output_cols])).alias("value")
    )
    rows = df_kafka_output.collect()
    for r in rows:
        print("KEY:", r["key"])
        print("VALUE:", r["value"])

    (df_kafka_output.write
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("topic", "health_data_predicted")
        .save()
    )


df = spark \
  .readStream \
  .format("kafka") \
  .option("kafka.bootstrap.servers", "localhost:9092") \
  .option("subscribe", "health_data") \
  .option("startingOffsets", "earliest") \
  .load()

query = (
    df.writeStream
    .foreachBatch(process)
    .option("checkpointLocation", "./checkpoints_diabetes_streaming")
    .outputMode("append")
    .start()
)
query.awaitTermination()
