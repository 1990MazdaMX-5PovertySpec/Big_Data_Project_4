FROM python:3.14-slim-bookworm

LABEL maintainer="ais-collision-detection"
LABEL description="AIS vessel collision detection using PySpark on Python 3.14"

ARG JAVA_VERSION=17
ARG SPARK_VERSION=3.5.4

ENV JAVA_HOME=/usr/lib/jvm/java-${JAVA_VERSION}-openjdk-amd64
ENV SPARK_HOME=/opt/spark
ENV PATH="${JAVA_HOME}/bin:${SPARK_HOME}/bin:${PATH}"

ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

ENV HADOOP_HOME=/opt/hadoop-stub
ENV JAVA_OPTS="-Dlog4j2.formatMsgNoLookups=true"

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-${JAVA_VERSION}-jre-headless \
        procps \
        wget \
        build-essential \
        pkg-config \
        libpng-dev \
        libfreetype6-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN wget -q "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" \
    -O /tmp/spark.tgz \
 && mkdir -p /opt/spark \
 && tar -xzf /tmp/spark.tgz -C /opt/spark --strip-components=1 \
 && rm /tmp/spark.tgz

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
 && pip install --no-cache-dir -r /tmp/requirements.txt

RUN mkdir -p /opt/hadoop-stub/bin

WORKDIR /app

COPY ais_collision_detection.py /app/ais_collision_detection.py

VOLUME ["/data", "/output"]

ENTRYPOINT ["python3", "ais_collision_detection.py", "--output", "/output"]
CMD ["--help"]
