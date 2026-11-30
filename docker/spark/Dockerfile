FROM apache/spark:3.5.3-python3

USER root

# Installer curl pour télécharger les JARs officiels depuis Maven Central
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# Télécharger les JARs compatibles Spark 3.5.3 / Scala 2.12 / Hadoop 3.3.4 :
# 1. Delta Lake (3.2.1)
# 2. MinIO / S3A (hadoop-aws 3.3.4 + aws-java-sdk-bundle)
# 3. Kafka Streaming (spark-sql-kafka + kafka-clients + commons-pool2)
# 4. Driver JDBC PostgreSQL
RUN curl -fsSL https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar -o /opt/spark/jars/delta-spark_2.12-3.2.1.jar \
 && curl -fsSL https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar -o /opt/spark/jars/delta-storage-3.2.1.jar \
 && curl -fsSL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
 && curl -fsSL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
 && curl -fsSL https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar -o /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.3.jar \
 && curl -fsSL https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar -o /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
 && curl -fsSL https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.1/kafka-clients-3.5.1.jar -o /opt/spark/jars/kafka-clients-3.5.1.jar \
 && curl -fsSL https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar -o /opt/spark/jars/commons-pool2-2.11.1.jar \
 && curl -fsSL https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar -o /opt/spark/jars/postgresql-42.7.4.jar

# 1. Delta Lake Python (sans retélécharger les 318 Mo de pyspark déjà présent dans l'image)
RUN pip install --no-cache-dir --no-deps delta-spark==3.2.1

# 2. Librairies Python pour M1 (GX, Postgres, MinIO) et M2 (MLflow client, Pandas, Numpy)
RUN pip install --no-cache-dir \
    notebook==6.5.7 \
    great-expectations==0.18.21 \
    psycopg2-binary==2.9.9 \
    boto3==1.35.36 \
    mlflow-skinny==2.16.2 \
    pandas==2.0.3 \
    numpy==1.24.4 \
    requests \
    faker

# Copier la configuration Spark par défaut (Delta + MinIO S3A)
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER spark