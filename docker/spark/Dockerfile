# Image unique utilisee par le Master, les 2 Workers, le History Server et Jupyter.
# Meme image partout => memes versions de Spark, Scala, Java et Python sur le driver et les executors.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3-pip curl \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt

# Jars pre-telecharges (pas de --packages au runtime => demarrage rapide et reproductible)
ARG MAVEN=https://repo1.maven.org/maven2
ARG SPARK_PACKAGES=https://repos.spark-packages.org
RUN cd /opt/spark/jars \
 && curl -fsSLO ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
 && curl -fsSLO ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
 && curl -fsSLO ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -fsSLO ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
 && curl -fsSLO ${MAVEN}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
 && curl -fsSLO ${MAVEN}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
 && curl -fsSLO ${MAVEN}/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar \
 && curl -fsSLO ${MAVEN}/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar \
 && curl -fsSLO ${SPARK_PACKAGES}/graphframes/graphframes/0.8.4-spark3.5-s_2.12/graphframes-0.8.4-spark3.5-s_2.12.jar

# Le module Python "graphframes" est livre dans le jar : on l'extrait dans site-packages
COPY extract_graphframes.py /tmp/extract_graphframes.py
RUN python3 /tmp/extract_graphframes.py /opt/spark/jars/graphframes-0.8.4-spark3.5-s_2.12.jar

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

ENV SPARK_HOME=/opt/spark \
    PATH="/opt/spark/bin:/opt/spark/sbin:${PATH}" \
    PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/workspace/jobs" \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

RUN mkdir -p /opt/spark-events /workspace
WORKDIR /workspace
