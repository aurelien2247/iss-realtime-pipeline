FROM python:3.12-slim
WORKDIR /app
COPY producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer/iss_producer.py data/telemetry_dictionary.csv ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "iss_producer.py"]
