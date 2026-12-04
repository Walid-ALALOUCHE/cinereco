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

## Train and evaluate on MovieLens 1M

Use Python 3.11 on the host. From the repository folder in PowerShell:

```powershell
python scripts/download_data.py
New-Item -ItemType Directory -Force output | Out-Null
docker compose up -d --scale spark-worker=1
docker compose port spark-master 8080
```

Open the reported dashboard address and verify that one worker is ALIVE.
For the first end-to-end check, generate recommendations for 50 profiles:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master /opt/cinereco/scripts/train.py --user-limit 50
```

Run the same command without `--user-limit 50` for the full evaluation.
The limit affects scoring and evaluation only. ALS always fits on the full
training split. The pipeline uses each viewer's five most recent ratings for
testing, and excludes any already-rated training movies before ranking. A
held-out rating of 4 or 5 is relevant. ALS and popularity use the same
candidates and evaluate the same users. Metrics are averaged across eligible
users, and relevant test films outside the training catalog are counted separately.

The pipeline writes recommendations, favorites and trending films as Parquet
under `output/`, plus Recall@10 and NDCG@10 in `output/metrics.json`. Successful
reruns replace those generated results.

## Run the local demo

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r app/requirements.txt
.\.venv\Scripts\python.exe -m streamlit run app/streamlit_app.py
```

Choose a viewer to compare ALS and popularity, or choose New viewer to show
globally popular films.

## Measure one worker versus three

Use `docker compose up -d --scale spark-worker=1` and then repeat the fitting
command below three times. Confirm the worker count on the master dashboard.
Scale to three with `docker compose up -d --scale spark-worker=3`, verify all
three workers are ALIVE, and repeat the same command three times:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master --executor-cores 2 --executor-memory 1g /opt/cinereco/scripts/train.py --fit-only
```

Compare the median printed ALS fit seconds and record the allocated cores from
the dashboard. This times model fitting after materializing the training split.
Both configurations use the same data and model parameters on the same host.

## Dataset attribution

MovieLens 1M is provided by GroupLens at https://grouplens.org/datasets/movielens/1m/.
Read the downloaded dataset README for usage terms. Dataset and generated
results stay local. The local demo is suitable for the course presentation.

## Try the synthetic demo

If MovieLens is unavailable, run these commands from the repository:

```powershell
python scripts/generate_demo_data.py
New-Item -ItemType Directory -Force output | Out-Null
docker compose up -d
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.host=spark-master /opt/cinereco/scripts/train.py --data-dir /opt/cinereco/data/synthetic
```

This generates fictional titles and ratings and writes demo results to the
same output directory. Label results from this dataset as synthetic. Use
MovieLens for the course benchmark. If a trusted download of the MovieLens
archive already exists, place it at `data/ml-1m.zip` before running
`python scripts/download_data.py`.

## MovieLens 1M results

The full run trained on 970,009 ratings and exported ten unique recommendations
per method for each of 6,040 profiles, excluding films in each viewer's training
history. The ranking evaluation included 5,546 viewers with relevant films in
the training catalog. Two relevant held-out ratings fell outside that catalog.

| Method | Recall@10 | NDCG@10 |
| --- | ---: | ---: |
| ALS | 0.0194 | 0.0105 |
| Popularity | 0.0553 | 0.0389 |

Popularity led on both metrics for this temporal split and ALS configuration.

| Workers | Allocated cores | ALS fit trials (s) | Median (s) |
| ---: | ---: | --- | ---: |
| 1 | 2 | 24.10, 26.63, 33.92 | 26.63 |
| 3 | 6 | 49.83, 52.76, 60.79 | 52.76 |

The timed trials used the same dataset, ALS parameters, two cores per executor,
and 1 GiB of executor memory. Each run capped total cores at 2 or 6 and requested
a scheduler registration ratio of 1.0. All executors ran on a single Windows
laptop through Docker Desktop. Three workers took about twice as long here.
These measurements describe this setup and dataset.

## Host the portfolio demo

The app falls back to the synthetic Spark export in `app/demo_data` when local
training results are unavailable. The demo uses fictional films and ratings.
The MovieLens research data and exports stay under ignored local directories.

In Streamlit Community Cloud, select the Cinereco repository, the main branch
after merging the portfolio demo, and `app/streamlit_app.py` as the entrypoint.
Select Python 3.11. Dependencies are declared in `app/requirements.txt`.
