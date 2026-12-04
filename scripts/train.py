"""Train ALS, compare rankings, and export recommendations for the demo."""
import argparse
import json
from math import log2
from pathlib import Path
from time import perf_counter

from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession, Window, functions as F

ROOT = Path(__file__).resolve().parents[1]
K = 10


def load_data(spark, directory):
    ratings = spark.read.option("sep", "::").schema(
        "user_id INT, movie_id INT, rating INT, timestamp LONG"
    ).csv(str(directory / "ratings.dat"))
    movies = spark.read.option("sep", "::").option("encoding", "ISO-8859-1").schema(
        "movie_id INT, title STRING, genres STRING"
    ).csv(str(directory / "movies.dat"))
    return ratings, movies


def top_ten(scores):
    ranking = Window.partitionBy("user_id").orderBy(
        F.desc("score"), F.asc("movie_id")
    )
    return scores.withColumn("rank", F.row_number().over(ranking)).filter(
        F.col("rank") <= K
    )


def evaluate(recommendations, relevant, method):
    sizes = relevant.groupBy("user_id").agg(F.count("*").alias("relevant"))
    hits = recommendations.join(relevant, ["user_id", "movie_id"]).groupBy(
        "user_id"
    ).agg(
        F.count("*").alias("hits"),
        F.sum(1 / F.log2(F.col("rank") + 1)).alias("dcg"),
    )
    totals = sizes.join(hits, "user_id", "left").fillna(0, ["hits", "dcg"])
    rows = totals.select("relevant", "hits", "dcg").collect()
    if not rows:
        raise RuntimeError("No users have relevant test films in the training catalog.")
    recall = sum(row.hits / row.relevant for row in rows) / len(rows)
    ndcg = sum(
        row.dcg / sum(1 / log2(rank + 1)
                      for rank in range(1, min(K, row.relevant) + 1))
        for row in rows
    ) / len(rows)
    return {"method": method, "users": len(rows), "recall_at_10": recall,
            "ndcg_at_10": ndcg}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fit-only", action="store_true")
    parser.add_argument("--user-limit", type=int, help="Limit scoring to the first N user IDs")
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data" / "ml-1m")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "output")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("CineReco ALS").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        ratings, movies = load_data(spark, args.data_dir)
        newest_first = Window.partitionBy("user_id").orderBy(
            F.desc("timestamp"), F.asc("movie_id")
        )
        split = ratings.withColumn("position", F.row_number().over(newest_first))
        train = split.filter(F.col("position") > 5).drop("position").cache()
        test = split.filter(F.col("position") <= 5).drop("position")
        print(f"Training ratings: {train.count()}", flush=True)

        start = perf_counter()
        model = ALS(
            userCol="user_id", itemCol="movie_id", ratingCol="rating",
            rank=20, maxIter=10, regParam=0.1, seed=42,
            coldStartStrategy="drop",
        ).fit(train)
        fit_seconds = perf_counter() - start
        print(f"ALS fit: {fit_seconds:.2f} s", flush=True)
        if args.fit_only:
            return

        catalog = train.groupBy("movie_id").agg(
            F.sum(F.when(F.col("rating") >= 4, 1).otherwise(0)).cast("double").alias("score")
        )
        users = train.select("user_id").distinct()
        if args.user_limit is not None:
            users = users.orderBy("user_id").limit(args.user_limit)
        seen = train.select("user_id", "movie_id")
        candidates = users.crossJoin(F.broadcast(catalog)).join(
            seen, ["user_id", "movie_id"], "left_anti"
        )
        popularity = top_ten(candidates).cache()
        personalized = top_ten(
            model.transform(candidates.drop("score")).withColumnRenamed("prediction", "score")
        ).cache()

        relevant_all = test.filter(F.col("rating") >= 4).join(
            users, "user_id"
        ).select("user_id", "movie_id")
        relevant = relevant_all.join(catalog.select("movie_id"), "movie_id", "left_semi")
        metrics = {
            "dataset": args.data_dir.name,
            "als_fit_seconds": fit_seconds,
            "excluded_relevant_cold_items": relevant_all.count() - relevant.count(),
            "ranking_metrics": [
                evaluate(personalized, relevant, "ALS"),
                evaluate(popularity, relevant, "Popularity"),
            ],
        }

        output = args.output_dir
        output.mkdir(parents=True, exist_ok=True)
        results = personalized.withColumn("method", F.lit("ALS")).unionByName(
            popularity.withColumn("method", F.lit("Popularity"))
        ).join(movies, "movie_id").select(
            "user_id", "movie_id", "rank", "score", "method", "title", "genres"
        )
        results.write.mode("overwrite").parquet(str(output / "recommendations"))
        favorites = train.filter(F.col("rating") >= 4).join(users, "user_id")
        favorites = favorites.withColumn("position", F.row_number().over(
            Window.partitionBy("user_id").orderBy(
                F.desc("rating"), F.desc("timestamp"), F.asc("movie_id")
            )
        )).filter(F.col("position") <= 5)
        favorites.join(movies, "movie_id").select(
            "user_id", "title", "rating", "position"
        ).write.mode("overwrite").parquet(str(output / "favorites"))
        catalog.join(movies, "movie_id").orderBy(
            F.desc("score"), F.asc("movie_id")
        ).limit(K).write.mode("overwrite").parquet(str(output / "trending"))
        (output / "metrics.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
        print(json.dumps(metrics, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
