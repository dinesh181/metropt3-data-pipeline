FROM apache/spark:4.0.1-python3

USER root

# Install the MinIO Python client
RUN python3 -m pip install \
    --no-cache-dir \
    minio==7.2.20

# Run Spark as a non-root user
USER 185
