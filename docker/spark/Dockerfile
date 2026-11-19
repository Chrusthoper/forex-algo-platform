FROM apache/spark:3.5.3

# Conector Kafka para Structured Streaming. Se hornean los JARs para que el job
# arranque sin depender de Maven en tiempo de ejecucion.
USER root

ARG SPARK_VERSION=3.5.3
ARG KAFKA_CLIENT_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1

ADD https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/${KAFKA_CLIENT_VERSION}/kafka-clients-${KAFKA_CLIENT_VERSION}.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar /opt/spark/jars/

RUN chmod 644 /opt/spark/jars/*.jar \
    && mkdir -p /checkpoints \
    && chown spark:spark /checkpoints

USER spark
