ARG JAVA_IMAGE=json-storage-trino-capacity-coordinator:483
FROM ${JAVA_IMAGE}
ENV SPARK_HOME=/opt/spark-4.1.2-bin-hadoop3
ADD spark-4.1.2-bin-hadoop3.tgz /opt/
COPY iceberg-spark-runtime-4.1_2.13-1.11.0.jar iceberg-aws-bundle-1.11.0.jar /opt/spark-4.1.2-bin-hadoop3/jars/
USER root
ADD jdk21.tar.gz /opt/probe-jdk/
RUN set -eu; for jdk in /opt/probe-jdk/*; do test -x "$jdk/bin/java"; ln -s "$jdk" /opt/java21; done
ENV JAVA_HOME=/opt/java21
ENV PATH=/opt/java21/bin:${PATH}
USER trino
