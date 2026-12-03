FROM python:3.12-slim-bookworm

RUN pip install --no-cache-dir \
    "confluent-kafka[avro,schemaregistry]==2.16.2" \
    fastavro==1.13.1 \
    pyyaml==6.0.4 \
    "psycopg[binary]==3.3.9"

WORKDIR /app
