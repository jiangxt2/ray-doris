ARG DORIS_VERSION=4.0.6
FROM apache/doris:fe-${DORIS_VERSION}

COPY fe.conf /opt/apache-doris/fe/conf/fe.conf
