from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Read-Clean-Order-Parquet")
    .master("spark://ubuntu-2204.linuxvmimages.local:7077")
    .getOrCreate()
)

clean_orders = (
    spark.read
    .option("basePath", "file:///home/ubuntu/git_practice/my_project/data/clean_orders")
    .parquet("file:///home/ubuntu/git_practice/my_project/data/clean_orders")
)

print("++++++++++++++++++++++++++++++++++++++++++++++++++++++Clean orders schema:")
clean_orders.printSchema()

print("Clean orders:")
clean_orders.show(truncate=False)

print("Clean order count++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++=======:", clean_orders.count())

spark.stop()
