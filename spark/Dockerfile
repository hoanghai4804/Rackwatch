FROM apache/spark:3.5.6-python3

USER root

# The image ships Spark (JVM) but not the `pyspark` Python module, so `python3 streaming_job.py`
# would fail with "No module named pyspark". Same version as the image.
RUN pip3 install --no-cache-dir pyspark==3.5.6

# Named volumes are mounted on these paths: creating them here owned by `spark`
# makes the volumes writable without running the container as root
RUN mkdir -p /tmp/.ivy2 /checkpoints && chown -R spark:spark /tmp/.ivy2 /checkpoints

USER spark
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY streaming_job.py .

CMD ["python3", "streaming_job.py"]
