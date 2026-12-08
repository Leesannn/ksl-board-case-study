FROM python:3.11-slim-bookworm AS api
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY demo/requirements-api.txt .
RUN pip install --no-cache-dir -r requirements-api.txt
COPY demo/api.py demo/learning_events.py demo/kafka_delivery.py demo/verify.py ./
CMD ["uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8000"]

FROM maven:3.9.9-eclipse-temurin-17 AS connector
WORKDIR /build
COPY demo/pom.xml .
RUN mvn -B -q org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/jars

FROM python:3.11-slim-bookworm AS stream
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 SPARK_LOCAL_IP=127.0.0.1
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir pyspark==3.5.5 pymongo==4.11.3
COPY --from=connector /jars /opt/kafka-connector
COPY demo/stream.py .
CMD ["python", "stream.py"]
