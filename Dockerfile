FROM apache/spark-py:latest

USER root

# Install Python dependencies
RUN pip install --no-cache-dir \
    delta-spark==3.2.1 \
    faker \
    numpy \
    pandas

# Create directories for data and checkpoints
RUN mkdir -p /tmp/delta-checkpoints /opt/spark/work-dir/data/raw/clicks /opt/spark/work-dir/data/raw/conversions

WORKDIR /opt/spark/work-dir
