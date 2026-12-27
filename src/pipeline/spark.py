"""One place to create the SparkSession, so every job uses the same settings."""

from pyspark.sql import SparkSession


def get_spark(app_name: str = "upi-recon-pipeline") -> SparkSession:
    """Create (or reuse) a local SparkSession configured for this project."""
    spark = (
        SparkSession.builder.appName(app_name)
        # local[*] = run Spark on this machine, using every CPU core.
        .master("local[*]")
        # The default of 200 shuffle partitions is meant for big clusters;
        # on a 2-core machine it just creates 200 tiny tasks.
        .config("spark.sql.shuffle.partitions", "8")
        # All timestamps in this project are Indian time.
        .config("spark.sql.session.timeZone", "Asia/Kolkata")
        # With "dynamic", overwriting a partitioned table replaces only the
        # date partitions present in the new data, not the whole table.
        # This is what makes re-running one day safe (idempotent).
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Keep folder values like date=2026-12-01 as plain strings
        # instead of letting Spark guess a type.
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
