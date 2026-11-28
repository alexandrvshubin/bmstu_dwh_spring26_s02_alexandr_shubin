FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*
RUN mkdir -p /opt/airflow-jars && chown airflow:0 /opt/airflow-jars

USER airflow
RUN pip install --no-cache-dir apache-airflow==2.10.5 pyspark==3.5.4 boto3==1.36.3 confluent-kafka==2.15.0
RUN cd /opt/airflow-jars && \
    curl -fsSLO --retry 3 https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fsSLO --retry 3 https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar