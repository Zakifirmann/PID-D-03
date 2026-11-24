FROM python:3.11-slim

WORKDIR /app

COPY src/bridge/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY src/bridge ./src/bridge

ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1

CMD ["python", "-m", "src.bridge.mqtt_to_kafka"]
