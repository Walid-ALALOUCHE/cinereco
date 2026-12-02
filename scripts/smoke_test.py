from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder.appName("CineReco smoke test").getOrCreate()
    try:
        context = spark.sparkContext
        context.setLogLevel("WARN")
        total = context.parallelize(range(1, 101), 2).sum()
        if total != 5050:
            raise RuntimeError(f"Unexpected sum: {total}")
        print(f"CineReco smoke test passed on {context.master}: sum = {total}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
