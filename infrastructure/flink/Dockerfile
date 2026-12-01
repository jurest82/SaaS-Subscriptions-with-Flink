FROM flink:2.3.0-java17

USER root

RUN apt-get update -y \
    && apt-get install -y --no-install-recommends python3 python3-pip python3-dev \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/bin/python3 /usr/bin/python

RUN pip3 install --no-cache-dir --break-system-packages apache-flink==2.3.0 "psycopg[binary]==3.3.9"

ARG MAVEN=https://repo1.maven.org/maven2/org/apache/flink
ARG KAFKA_CONNECTOR=flink-sql-connector-kafka-5.1.0-2.3.jar
ARG KAFKA_CONNECTOR_SHA1=233845d42da533e613f4cb15f759858481cf3bfe
ARG AVRO_CONFLUENT=flink-sql-avro-confluent-registry-2.3.0.jar
ARG AVRO_CONFLUENT_SHA1=359fa69596edcea4666d96487a52f73f8fd40f7a

RUN cd /opt/flink/lib \
    && curl -fsSLO "$MAVEN/flink-sql-connector-kafka/5.1.0-2.3/$KAFKA_CONNECTOR" \
    && curl -fsSLO "$MAVEN/flink-sql-avro-confluent-registry/2.3.0/$AVRO_CONFLUENT" \
    && echo "$KAFKA_CONNECTOR_SHA1  $KAFKA_CONNECTOR" | sha1sum -c - \
    && echo "$AVRO_CONFLUENT_SHA1  $AVRO_CONFLUENT" | sha1sum -c - \
    && chown flink:flink /opt/flink/lib/*.jar

RUN mkdir -p /opt/flink/checkpoints && chown flink:flink /opt/flink/checkpoints

USER flink
