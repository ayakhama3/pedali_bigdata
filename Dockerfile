# Image commune : Spark Master, Workers et Jupyter (même Python partout)
FROM apache/spark:3.5.3-python3

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-pip curl \
    && rm -rf /var/lib/apt/lists/*

# Connecteur S3A pour MinIO (versions alignées sur Hadoop 3.3.4 livré avec Spark 3.5.x)
RUN curl -fsSL -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    && curl -fsSL -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# PySpark vient de /opt/spark (pas de pip pyspark) pour garantir la même version partout
ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV PYSPARK_PYTHON=python3

RUN pip3 install --no-cache-dir jupyterlab pandas matplotlib networkx kafka-python graphframes==0.6 \
    && pip3 install --no-cache-dir --no-deps delta-spark==3.2.0

# Connecteurs Kafka, Delta Lake et GraphFrames intégrés à l'image : aucune résolution Maven au
# lancement des notebooks, la démonstration fonctionne donc sans accès Internet.
RUN cd /opt/spark/jars && M=https://repo1.maven.org/maven2 \
    && for u in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar \
      io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar \
      io/graphframes/graphframes-spark3_2.12/0.10.0/graphframes-spark3_2.12-0.10.0.jar \
      io/graphframes/graphframes-graphx-spark3_2.12/0.10.0/graphframes-graphx-spark3_2.12-0.10.0.jar \
    ; do curl -fsSL --retry 3 -O "$M/$u" || exit 1; done && chmod 644 *.jar

RUN mkdir -p /home/spark/work && chown -R spark:spark /home/spark
USER spark
WORKDIR /home/spark/work
