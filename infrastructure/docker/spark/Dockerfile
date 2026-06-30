# Production Spark image with all pipeline dependencies pre-installed.
# Based on official Bitnami Spark image for stability.
#
# Build:  docker build -t your-registry/ecommerce-spark:3.5.1 -f infrastructure/docker/spark/Dockerfile .
# Push:   docker push your-registry/ecommerce-spark:3.5.1

FROM bitnami/spark:3.5.1

USER root

# System dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-pip \
    && rm -rf /var/lib/apt/lists/*

# Python dependencies
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

# Pipeline source code
WORKDIR /app
COPY config/       /app/config/
COPY utils/        /app/utils/
COPY processing/   /app/processing/
COPY data_quality/ /app/data_quality/
COPY ingestion/    /app/ingestion/
COPY .env.example  /app/.env.example

# Delta Lake JAR (needed at spark-submit time)
RUN curl -o /opt/bitnami/spark/jars/delta-core_2.12-3.1.0.jar \
    https://repo1.maven.org/maven2/io/delta/delta-core_2.12/3.1.0/delta-core_2.12-3.1.0.jar

# S3A / Hadoop AWS connector
RUN curl -o /opt/bitnami/spark/jars/hadoop-aws-3.3.4.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar

USER 1001
