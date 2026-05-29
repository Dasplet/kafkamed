import json
import os
import time
from datetime import datetime, timezone

import joblib
import pandas as pd
from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, IntegerType, DoubleType, StringType
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "heart-records")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "kafkamed")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "predictions")
MODEL_PATH = os.getenv("MODEL_PATH", "/app/models/heart_model.pkl")

FEATURE_COLUMNS = [
    "Age", "Sex", "ChestPainType", "RestingBP", "Cholesterol",
    "FastingBS", "RestingECG", "MaxHR", "ExerciseAngina",
    "Oldpeak", "ST_Slope"
]

schema = StructType([
    StructField("Age", IntegerType(), True),
    StructField("Sex", StringType(), True),
    StructField("ChestPainType", StringType(), True),
    StructField("RestingBP", IntegerType(), True),
    StructField("Cholesterol", IntegerType(), True),
    StructField("FastingBS", IntegerType(), True),
    StructField("RestingECG", StringType(), True),
    StructField("MaxHR", IntegerType(), True),
    StructField("ExerciseAngina", StringType(), True),
    StructField("Oldpeak", DoubleType(), True),
    StructField("ST_Slope", StringType(), True),
    StructField("HeartDisease", IntegerType(), True),
    StructField("patient_id", IntegerType(), True),
    StructField("event_time", StringType(), True),
])

def wait_for_model():
    while not os.path.exists(MODEL_PATH):
        print("Esperando modelo entrenado...")
        time.sleep(5)
    print("Modelo encontrado:", MODEL_PATH)
    return joblib.load(MODEL_PATH)

MODEL = wait_for_model()
mongo = MongoClient(MONGO_URI)
collection = mongo[MONGO_DB][MONGO_COLLECTION]

def process_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return

    pdf = batch_df.toPandas()
    if pdf.empty:
        return

    features = pdf[FEATURE_COLUMNS].copy()
    pred = MODEL.predict(features)
    proba = MODEL.predict_proba(features)[:, 1]

    documents = []
    now = datetime.now(timezone.utc).isoformat()

    for i, row in pdf.iterrows():
        original = row.to_dict()
        prediction = int(pred[i])
        probability = round(float(proba[i]), 4)

        original["prediction"] = prediction
        original["risk_label"] = "riesgo" if prediction == 1 else "sin riesgo"
        original["risk_probability"] = probability
        original["processed_at"] = now
        original["batch_id"] = int(batch_id)

        documents.append(original)

    if documents:
        collection.insert_many(documents)
        print(f" Batch {batch_id}: insertados {len(documents)} documentos en MongoDB")

def main():
    spark = (
        SparkSession.builder
        .appName("KafkaMedStructuredStreaming")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw.selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), schema).alias("data"))
        .select("data.*")
    )

    query = (
        parsed.writeStream
        .foreachBatch(process_batch)
        .outputMode("append")
        .option("checkpointLocation", "/tmp/kafkamed-checkpoints")
        .start()
    )

    print("Consumidor Spark escuchando topic:", TOPIC)
    query.awaitTermination()

if __name__ == "__main__":
    main()
