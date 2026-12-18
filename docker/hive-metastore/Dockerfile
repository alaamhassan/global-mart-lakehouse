FROM apache/hive:4.0.0

USER root

ENV MYSQL_CONNECTOR_VERSION=8.3.0

RUN apt-get update && \
    apt-get install -y \
        curl \
        gettext &&\
    rm -rf /var/lib/apt/lists/* && \
    curl -fL \
    https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/${MYSQL_CONNECTOR_VERSION}/mysql-connector-j-${MYSQL_CONNECTOR_VERSION}.jar \
    -o /opt/hive/lib/mysql-connector-j.jar && \
    chown -R hive:hive /opt/hive/lib/mysql-connector-j.jar

ENV HADOOP_AWS_VERSION=3.3.6
ENV AWS_SDK_BUNDLE_VERSION=1.12.367

RUN curl -fL "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
      -o /opt/hive/lib/hadoop-aws-${HADOOP_AWS_VERSION}.jar && \
    curl -fL "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
      -o /opt/hive/lib/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar && \
    chown hive:hive /opt/hive/lib/hadoop-aws-${HADOOP_AWS_VERSION}.jar /opt/hive/lib/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar

# Switch back to hive user (security best practice)
USER hive