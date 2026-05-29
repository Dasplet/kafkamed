# KafkaMed

Proyecto de Big Data para simular una plataforma de monitoreo cardiaco en streaming usando Apache Kafka, Spark Structured Streaming, MongoDB, Flask, Docker y Power BI.

La idea del proyecto es tomar un dataset de pacientes, enviarlo como si fueran datos que llegan en tiempo real, procesarlo con Spark, aplicar un modelo de machine learning para predecir riesgo cardiaco y finalmente mostrar los resultados en una API y en un dashboard.

---

## ¿Qué hace este proyecto?

KafkaMed simula el flujo de datos de una clínica que quiere detectar posibles pacientes con riesgo de falla cardiaca.

El flujo general es:

```text
CSV de pacientes
        ↓
Productor Kafka
        ↓
Topic heart-records
        ↓
Spark Structured Streaming
        ↓
Modelo de Machine Learning
        ↓
MongoDB
        ↓
API Flask
        ↓
Power BI
```

En resumen:

* El productor lee el dataset fila por fila.
* Kafka recibe cada paciente como un mensaje JSON.
* Spark consume esos mensajes en streaming.
* El modelo ML clasifica cada paciente como `riesgo` o `sin riesgo`.
* MongoDB guarda los resultados.
* Flask expone los datos por medio de una API.
* Power BI usa la API para construir el dashboard.

---

## Tecnologías usadas

* Apache Kafka
* Zookeeper
* PySpark Structured Streaming
* MongoDB
* Flask
* Scikit-learn
* Docker Compose
* Power BI
* Python

---

## Estructura del proyecto

```text
kafkamed_project/
├── api/
│   ├── app.py
│   ├── Dockerfile
│   └── requirements.txt
│
├── consumer/
│   ├── consumer.py
│   ├── Dockerfile
│   └── requirements.txt
│
├── producer/
│   ├── producer.py
│   ├── Dockerfile
│   └── requirements.txt
│
├── trainer/
│   ├── train_model.py
│   ├── Dockerfile
│   └── requirements.txt
│
├── data/
│   └── heart_sample.csv
│
├── docs/
│   └── informe_tecnico_guia.md
│
├── powerbi/
│   └── medidas_dax.txt
│
├── scripts/
│   ├── check_endpoints.ps1
│   └── check_endpoints.sh
│
├── docker-compose.yml
├── README.md
└── .gitignore
```

---

## Dataset

El dataset usado es:

**Heart Failure Prediction Dataset**
Autor: `fedesoriano`
Fuente: Kaggle

Para correr el proyecto con el dataset completo, se debe descargar el archivo desde Kaggle y guardarlo con este nombre:

```text
data/heart.csv
```

El proyecto también incluye un archivo pequeño llamado:

```text
data/heart_sample.csv
```

Ese archivo sirve para hacer pruebas rápidas si todavía no se ha descargado el dataset completo.

---

## Requisitos

Para ejecutar este proyecto no es necesario instalar Kafka, Spark, MongoDB ni Python manualmente. Todo corre con Docker.

Solo se necesita tener instalado:

* Docker Desktop
* Git
* Power BI Desktop, para el dashboard
* Visual Studio Code, opcional pero recomendado

---

## Cómo ejecutar el proyecto

Primero se debe abrir una terminal dentro de la carpeta del proyecto:

```bash
cd kafkamed_project
```

Luego se levantan todos los servicios con:

```bash
docker compose up --build
```

La primera vez puede tardar un poco porque Docker descarga las imágenes necesarias y construye los contenedores.

Cuando el sistema esté funcionando, deberían aparecer mensajes parecidos a estos:

```text
Productor conectado a Kafka
Enviado paciente al topic heart-records
Consumidor Spark escuchando topic heart-records
Batch insertado en MongoDB
```

---

## Servicios que se levantan

El archivo `docker-compose.yml` levanta los siguientes servicios:

| Servicio       | Función                                         |
| -------------- | ----------------------------------------------- |
| zookeeper      | Coordina Kafka                                  |
| kafka          | Broker de mensajería                            |
| mongodb        | Base de datos donde se guardan las predicciones |
| trainer        | Entrena el modelo ML                            |
| producer       | Envía los pacientes a Kafka                     |
| spark-consumer | Lee Kafka, predice y guarda en MongoDB          |
| api            | Expone los datos para Power BI                  |

---

## Endpoints de la API

Cuando el proyecto esté corriendo, la API Flask queda disponible en:

```text
http://localhost:5000/
```

Endpoints principales:

```text
http://localhost:5000/patients
http://localhost:5000/predictions
http://localhost:5000/stats
http://localhost:5000/risk-summary
http://localhost:5000/active-alerts
```

Para cargar más registros en Power BI se puede usar:

```text
http://localhost:5000/predictions?limit=1000
```

---

## Qué devuelve cada endpoint

### `/patients`

Muestra información básica de los pacientes procesados.

### `/predictions`

Muestra las predicciones completas, incluyendo datos clínicos, clasificación del modelo y probabilidad de riesgo.

### `/stats`

Muestra un resumen general del sistema:

* Total de predicciones
* Cantidad de pacientes en riesgo
* Cantidad de pacientes sin riesgo
* Porcentaje de pacientes en riesgo
* Probabilidad promedio

### `/risk-summary`

Agrupa los resultados por tipo de riesgo.

### `/active-alerts`

Muestra solo los pacientes clasificados como `riesgo`.

---

## Ver logs

Para revisar que cada parte esté funcionando, se pueden usar estos comandos.

Productor:

```bash
docker compose logs -f producer
```

Consumidor Spark:

```bash
docker compose logs -f spark-consumer
```

API Flask:

```bash
docker compose logs -f api
```

Entrenamiento del modelo:

```bash
docker compose logs trainer
```

---

## Métricas del modelo

El modelo genera métricas como:

* Accuracy
* Precision
* Recall
* F1-score
* AUC-ROC
* Matriz de confusión


## Estado del proyecto

El sistema queda funcionando completamente en Docker y permite demostrar un pipeline de streaming desde Kafka hasta Power BI. Aunque el dataset viene de un CSV, el productor lo envía de forma gradual para simular datos en tiempo real.
