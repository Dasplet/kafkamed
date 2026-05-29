import os
from datetime import datetime, timezone

from bson import ObjectId
from flask import Flask, jsonify, request
from flask_cors import CORS
from pymongo import MongoClient, DESCENDING

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "kafkamed")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "predictions")

app = Flask(__name__)
CORS(app)

client = MongoClient(MONGO_URI)
collection = client[MONGO_DB][MONGO_COLLECTION]

def serialize_doc(doc):
    doc["_id"] = str(doc["_id"])
    return doc

@app.get("/")
def home():
    return jsonify({
        "project": "KafkaMed",
        "status": "ok",
        "endpoints": ["/patients", "/predictions", "/stats", "/risk-summary"]
    })

@app.get("/patients")
def patients():
    limit = int(request.args.get("limit", 50))
    docs = collection.find({}, {"patient_id": 1, "Age": 1, "Sex": 1, "ChestPainType": 1, "processed_at": 1}).sort("processed_at", DESCENDING).limit(limit)
    return jsonify([serialize_doc(doc) for doc in docs])

@app.get("/predictions")
def predictions():
    limit = int(request.args.get("limit", 100))
    docs = collection.find({}).sort("processed_at", DESCENDING).limit(limit)
    return jsonify([serialize_doc(doc) for doc in docs])

@app.get("/stats")
def stats():
    total = collection.count_documents({})
    high_risk = collection.count_documents({"prediction": 1})
    low_risk = collection.count_documents({"prediction": 0})

    avg_pipeline = list(collection.aggregate([
        {"$group": {"_id": None, "avg_probability": {"$avg": "$risk_probability"}}}
    ]))
    avg_probability = avg_pipeline[0]["avg_probability"] if avg_pipeline else 0

    return jsonify({
        "total_predictions": total,
        "high_risk_count": high_risk,
        "low_risk_count": low_risk,
        "high_risk_percentage": round((high_risk / total) * 100, 2) if total else 0,
        "average_risk_probability": round(avg_probability, 4) if avg_probability else 0,
        "generated_at": datetime.now(timezone.utc).isoformat()
    })

@app.get("/risk-summary")
def risk_summary():
    pipeline = [
        {
            "$group": {
                "_id": "$risk_label",
                "count": {"$sum": 1},
                "avg_probability": {"$avg": "$risk_probability"}
            }
        },
        {"$sort": {"count": -1}}
    ]
    return jsonify([
        {
            "risk_label": item["_id"],
            "count": item["count"],
            "avg_probability": round(item["avg_probability"], 4)
        }
        for item in collection.aggregate(pipeline)
    ])

@app.get("/active-alerts")
def active_alerts():
    limit = int(request.args.get("limit", 50))
    docs = collection.find({"prediction": 1}).sort("risk_probability", DESCENDING).limit(limit)
    return jsonify([serialize_doc(doc) for doc in docs])

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False)
