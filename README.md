# cinereco
Distributed movie recommendation system built with PySpark, Spark MLlib ALS, Docker Compose, and Streamlit.

## Spark cluster quick start

From the repository folder, start Docker Desktop and run:

```powershell
docker compose up -d
docker compose ps
docker compose port spark-master 8080
```

Docker chooses an available loopback port for the dashboard. Open the address
printed by the last command, prefixed with http://, and wait for one worker
to show as ALIVE. Then submit a small job to verify the worker executes tasks:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master /opt/cinereco/scripts/smoke_test.py
```

The job should print a sum of 5050. Use `docker compose down` to stop this project.
