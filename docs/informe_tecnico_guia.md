# Informe técnico — KafkaMed

## 1. Introducción

KafkaMed es una plataforma de monitoreo cardiaco en streaming diseñada para simular el flujo continuo de registros clínicos desde equipos de diagnóstico. El objetivo del sistema es procesar estos registros en tiempo real, aplicar un modelo de clasificación de riesgo de falla cardiaca y almacenar los resultados para su consulta mediante una API REST y un dashboard en Power BI.

## 2. Arquitectura del sistema

La arquitectura implementada sigue un flujo de Big Data en streaming:

```text
CSV Kaggle → Productor Kafka → Broker Kafka → Spark Structured Streaming → Modelo ML → MongoDB → Flask API → Power BI
```

El productor Kafka lee el archivo `heart.csv` fila por fila y publica cada registro como un mensaje JSON en el topic `heart-records`. Kafka funciona como intermediario entre la fuente de datos y el motor de procesamiento, permitiendo desacoplar el envío de datos del consumo. Spark Structured Streaming lee el topic, deserializa los mensajes, aplica el modelo de machine learning y almacena la predicción en MongoDB. Finalmente, Flask expone endpoints para que Power BI pueda consultar los datos procesados.

## 3. Componentes implementados

### Productor Kafka

El archivo `producer.py` simula el ingreso de pacientes en tiempo real. Cada fila del dataset se transforma en JSON y se envía al topic `heart-records` con un intervalo configurable.

### Kafka

Kafka se ejecuta en Docker con la imagen de Confluent. El broker recibe los registros clínicos y los mantiene disponibles para que Spark los procese.

### Spark Structured Streaming

El consumidor `consumer.py` utiliza Spark Structured Streaming para leer mensajes desde Kafka. Cada microbatch se convierte a un DataFrame de Pandas para aplicar el modelo entrenado. Luego se genera la predicción, la probabilidad de riesgo y la marca temporal de procesamiento.

### Modelo de machine learning

El modelo se entrena con el dataset `Heart Failure Prediction` de Kaggle. Se usa un `RandomForestClassifier` dentro de un pipeline de Scikit-learn. Las variables numéricas se escalan con `StandardScaler` y las variables categóricas se transforman con `OneHotEncoder`.

Las métricas generadas por el sistema son:

- Accuracy
- Precision
- Recall
- F1-score
- AUC-ROC
- Matriz de confusión

Estas métricas quedan guardadas en `models/metrics.json`.

### MongoDB

MongoDB almacena cada predicción con los datos originales del paciente, la predicción del modelo, la probabilidad de riesgo y la fecha de procesamiento.

### Flask API

La API expone los siguientes endpoints:

- `/patients`: lista pacientes procesados.
- `/predictions`: lista predicciones completas.
- `/stats`: resumen general del sistema.
- `/risk-summary`: conteo por categoría de riesgo.
- `/active-alerts`: pacientes clasificados como de alto riesgo.

## 4. Decisiones de diseño

Se utiliza Docker Compose para evitar instalaciones manuales de Kafka, Spark, MongoDB y Python en el computador del estudiante. Esta decisión facilita la portabilidad del proyecto y permite ejecutar todo el pipeline con un solo comando.

Kafka reemplaza al socket simple porque ofrece persistencia de mensajes, tolerancia a fallos, escalabilidad mediante particiones y soporte para múltiples consumidores. En un sistema clínico, esto es importante porque los datos no deberían perderse si un consumidor se desconecta temporalmente.

MongoDB fue elegido porque almacena documentos JSON de forma natural, lo cual se ajusta bien al formato de los mensajes enviados por Kafka y procesados por Spark.

## 5. Análisis de resultados

El modelo clasifica cada paciente como `riesgo` o `sin riesgo`. La probabilidad de riesgo permite priorizar pacientes con mayor urgencia. En Power BI, la distribución de riesgo ayuda a visualizar la proporción de alertas, mientras que la evolución temporal permite observar si las alertas aumentan durante la simulación.

Para la entrega final, se deben copiar las métricas reales generadas en `metrics.json` después de entrenar con el dataset completo de Kaggle.

## 6. Ventajas de Kafka frente a un socket simple

Un socket simple conecta directamente un productor con un consumidor. Si el consumidor falla, los datos pueden perderse. Kafka, en cambio, guarda los mensajes en topics, permite múltiples consumidores y desacopla la fuente de datos del procesamiento. También permite escalar el sistema usando particiones y facilita la integración con herramientas como Spark Structured Streaming.

En este proyecto, Kafka hace que la arquitectura sea más cercana a un entorno real de Big Data, donde los datos llegan continuamente y deben procesarse con tolerancia a fallos.

## 7. Conclusiones

KafkaMed demuestra cómo una arquitectura de streaming puede aplicarse al monitoreo clínico. El sistema integra Kafka, Spark, MongoDB, Flask y Power BI para construir un pipeline completo desde la generación de datos hasta la visualización. La solución es portable porque se ejecuta con Docker Compose y puede adaptarse a otros dominios, como fraude financiero, mantenimiento predictivo o análisis de sensores industriales.
