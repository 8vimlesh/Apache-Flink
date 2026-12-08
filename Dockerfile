FROM flink:2.1.0-scala_2.12

USER root

RUN apt-get update && \
    apt-get install -y python3 python3-pip python3-venv && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

ENV PYFLINK_CLIENT_EXECUTABLE=/usr/bin/python

USER flink
