FROM python:3.11-slim

WORKDIR /app

COPY src/simulator/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY src/simulator ./src/simulator

ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1

CMD ["python", "-m", "src.simulator.mqtt_runner"]
