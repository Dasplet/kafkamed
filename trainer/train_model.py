import json
import os
from pathlib import Path

import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score, roc_auc_score, confusion_matrix
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

DATASET_PATH = os.getenv("DATASET_PATH", "/app/data/heart.csv")
FALLBACK_DATASET_PATH = os.getenv("FALLBACK_DATASET_PATH", "/app/data/heart_sample.csv")
MODEL_PATH = os.getenv("MODEL_PATH", "/app/models/heart_model.pkl")
METRICS_PATH = os.getenv("METRICS_PATH", "/app/models/metrics.json")

def load_dataset():
    path = DATASET_PATH if os.path.exists(DATASET_PATH) else FALLBACK_DATASET_PATH
    if not os.path.exists(path):
        raise FileNotFoundError("No se encontró el dataset. Coloca heart.csv en la carpeta data/.")
    print(f"📄 Entrenando con: {path}")
    return pd.read_csv(path)

def main():
    df = load_dataset()

    if "HeartDisease" not in df.columns:
        raise ValueError("El dataset debe tener la columna objetivo HeartDisease.")

    X = df.drop(columns=["HeartDisease"])
    y = df["HeartDisease"]

    categorical_cols = X.select_dtypes(include=["object"]).columns.tolist()
    numeric_cols = X.select_dtypes(exclude=["object"]).columns.tolist()

    preprocessor = ColumnTransformer(
        transformers=[
            ("num", StandardScaler(), numeric_cols),
            ("cat", OneHotEncoder(handle_unknown="ignore"), categorical_cols),
        ]
    )

    model = RandomForestClassifier(
        n_estimators=200,
        random_state=42,
        class_weight="balanced",
        max_depth=None
    )

    pipeline = Pipeline(steps=[
        ("preprocessor", preprocessor),
        ("classifier", model),
    ])

    stratify = y if y.nunique() > 1 else None
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.25, random_state=42, stratify=stratify
    )

    pipeline.fit(X_train, y_train)

    y_pred = pipeline.predict(X_test)
    y_prob = pipeline.predict_proba(X_test)[:, 1] if len(pipeline.classes_) > 1 else y_pred

    metrics = {
        "dataset_rows": int(len(df)),
        "features": X.columns.tolist(),
        "categorical_features": categorical_cols,
        "numeric_features": numeric_cols,
        "model": "RandomForestClassifier",
        "accuracy": round(float(accuracy_score(y_test, y_pred)), 4),
        "precision": round(float(precision_score(y_test, y_pred, zero_division=0)), 4),
        "recall": round(float(recall_score(y_test, y_pred, zero_division=0)), 4),
        "f1": round(float(f1_score(y_test, y_pred, zero_division=0)), 4),
        "auc_roc": round(float(roc_auc_score(y_test, y_prob)), 4) if y.nunique() > 1 else None,
        "confusion_matrix": confusion_matrix(y_test, y_pred).tolist(),
    }

    Path(MODEL_PATH).parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(pipeline, MODEL_PATH)

    with open(METRICS_PATH, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, ensure_ascii=False)

    print("✅ Modelo entrenado y guardado en", MODEL_PATH)
    print("📊 Métricas:", json.dumps(metrics, indent=2, ensure_ascii=False))

if __name__ == "__main__":
    main()
