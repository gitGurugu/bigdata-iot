FROM apache/spark:3.5.3

USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-pip \
    fonts-noto-cjk \
    && rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir \
    pandas==2.0.3 \
    numpy==1.24.4 \
    matplotlib==3.7.5 \
    seaborn==0.12.2 \
    pymongo==4.10.1 \
    python-dateutil==2.8.2

USER spark

ENV MPLCONFIGDIR=/tmp/matplotlib

WORKDIR /opt/spark
