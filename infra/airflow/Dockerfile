FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu AS spark-dist
FROM apache/airflow:2.10.5-python3.10

ARG AIRFLOW_VERSION=2.10.5
ARG ICEBERG_VERSION=1.11.0
ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG AIRFLOW_CONSTRAINTS=https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.10.txt
USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl openjdk-17-jre-headless && \
    apt-get clean && rm -rf /var/lib/apt/lists/*
COPY --from=spark-dist /opt/spark /opt/spark
RUN curl --retry 5 --retry-all-errors -fsSL -o /opt/spark/jars/iceberg-spark-runtime.jar \
      https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar && \
    curl --retry 5 --retry-all-errors -fsSL -o /opt/spark/jars/iceberg-aws-bundle.jar \
      https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar && \
    curl --retry 5 --retry-all-errors -fsSL -o /opt/spark/jars/hadoop-aws-${HADOOP_VERSION}.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar && \
    curl --retry 5 --retry-all-errors -fsSL -o /opt/spark/jars/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar
COPY configs/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
ENV SPARK_HOME=/opt/spark PATH=/opt/spark/bin:$PATH JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
USER airflow
RUN pip install --no-cache-dir --constraint "${AIRFLOW_CONSTRAINTS}" \
    apache-airflow==${AIRFLOW_VERSION} \
    apache-airflow-providers-apache-spark \
    apache-airflow-providers-docker
