FROM apache/spark:3.5.1
USER root
WORKDIR /app
# pyspark is pre-installed in the base image; only install additional deps
RUN pip install --no-cache-dir pyarrow==15.0.0
COPY . .
CMD ["sleep", "infinity"]
