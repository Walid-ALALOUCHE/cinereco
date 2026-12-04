FROM apache/spark:3.5.5-python3
USER root
RUN python3 -m pip install --no-cache-dir numpy==1.24.4
USER spark
