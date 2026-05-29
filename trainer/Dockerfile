FROM python:3.11-slim
WORKDIR /app
COPY trainer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY trainer/train_model.py .
CMD ["python", "train_model.py"]
