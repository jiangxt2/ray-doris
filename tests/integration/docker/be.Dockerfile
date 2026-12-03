ARG DORIS_VERSION=4.0.6
FROM apache/doris:be-${DORIS_VERSION}

COPY be.conf /opt/apache-doris/be/conf/be.conf
