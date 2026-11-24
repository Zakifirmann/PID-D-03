FROM apache/spark:3.5.1-python3

USER root

WORKDIR /app

COPY src/spark/requirements.txt ./requirements.txt
RUN pip3 install --no-cache-dir -r requirements.txt

# Pre-bake spark-sql-kafka-0-10 and transitive JARs into /opt/spark/jars so clean boot stays offline-ready.
RUN printf '%s\n' \
      'from pyspark.sql import SparkSession' \
      'spark = SparkSession.builder.master("local[1]").appName("fetch-kafka-jars").config("spark.ui.enabled", "false").getOrCreate()' \
      'spark.stop()' > /tmp/fetch_jars.py && \
    /opt/spark/bin/spark-submit \
      --master "local[1]" \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
      --conf spark.jars.ivy=/tmp/.ivy2 \
      /tmp/fetch_jars.py && \
    cp /tmp/.ivy2/jars/*.jar /opt/spark/jars/ && \
    rm -rf /tmp/.ivy2 /tmp/fetch_jars.py

COPY src/spark ./src/spark

RUN mkdir -p /app/checkpoints && \
    chown -R spark:spark /app /opt/spark/jars

USER spark

ENV PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    HOME=/tmp

CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "768m", "--conf", "spark.sql.shuffle.partitions=4", "/app/src/spark/streaming_job.py"]
