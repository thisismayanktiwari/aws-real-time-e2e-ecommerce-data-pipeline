import json
import sys

from awsglue.utils import getResolvedOptions
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    length,
    lower,
    sha2,
    struct,
    to_date,
    to_json,
    to_timestamp,
    trim,
    when,
)
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
)
from pyspark.storagelevel import StorageLevel


TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss 'UTC'"
RAW_COLUMNS = (
    "event_time",
    "event_type",
    "product_id",
    "category_id",
    "category_code",
    "brand",
    "price",
    "user_id",
    "user_session",
)
RAW_SCHEMA = StructType(
    [StructField(name, StringType(), True) for name in RAW_COLUMNS]
    + [StructField("_corrupt_record", StringType(), True)]
)


def _normalized_optional_string(
    column_name: str, lowercase: bool = False
) -> Column:
    value = trim(col(column_name))
    if lowercase:
        value = lower(value)
    return when(length(value) > 0, value)


def prepare_records(raw_records: DataFrame) -> DataFrame:
    """Parse, standardize, validate, and assign a stable composite event ID."""
    prepared = (
        raw_records
        .withColumn(
            "event_time_parsed",
            to_timestamp(trim(col("event_time")), TIMESTAMP_FORMAT),
        )
        .withColumn(
            "event_type_normalized",
            _normalized_optional_string("event_type", lowercase=True),
        )
        .withColumn("product_id_parsed", trim(col("product_id")).cast("long"))
        .withColumn("category_id_parsed", trim(col("category_id")).cast("long"))
        .withColumn(
            "category_code_normalized",
            _normalized_optional_string("category_code", lowercase=True),
        )
        .withColumn(
            "brand_normalized",
            _normalized_optional_string("brand", lowercase=True),
        )
        .withColumn("price_parsed", trim(col("price")).cast(DecimalType(18, 2)))
        .withColumn("user_id_parsed", trim(col("user_id")).cast("long"))
        .withColumn(
            "user_session_normalized",
            _normalized_optional_string("user_session"),
        )
    )
    prepared = prepared.withColumn(
        "rejection_reason",
        concat_ws(
            "|",
            when(col("_corrupt_record").isNotNull(), "malformed_json"),
            when(col("event_time_parsed").isNull(), "invalid_event_time"),
            when(col("event_type_normalized").isNull(), "missing_event_type"),
            when(col("product_id_parsed").isNull(), "invalid_product_id"),
            when(col("category_id_parsed").isNull(), "invalid_category_id"),
            when(col("price_parsed").isNull(), "invalid_price"),
            when(col("user_id_parsed").isNull(), "invalid_user_id"),
        ),
    )

    event_key = to_json(
        struct(
            col("event_time_parsed"),
            col("event_type_normalized"),
            col("product_id_parsed"),
            col("user_id_parsed"),
            col("user_session_normalized"),
        ),
        options={"ignoreNullFields": "false"},
    )
    return prepared.withColumn("event_id", sha2(event_key, 256)).withColumn(
        "event_date", to_date(col("event_time_parsed"))
    )


def _paths_overlap(first: str, second: str) -> bool:
    first = first.rstrip("/")
    second = second.rstrip("/")
    return (
        first == second
        or first.startswith(second + "/")
        or second.startswith(first + "/")
    )


def validate_paths(
    bronze_path: str, silver_path: str, rejects_path: str
) -> None:
    paths = {
        "Bronze input": bronze_path,
        "Silver output": silver_path,
        "rejects output": rejects_path,
    }
    names = list(paths)
    for index, first_name in enumerate(names):
        for second_name in names[index + 1 :]:
            if _paths_overlap(paths[first_name], paths[second_name]):
                raise ValueError(
                    f"{first_name} and {second_name} S3 paths must not overlap"
                )


def run_job(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    rejects_path: str,
) -> dict[str, int]:
    validate_paths(bronze_path, silver_path, rejects_path)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    raw_records = (
        spark.read.schema(RAW_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(bronze_path)
    )
    prepared = prepare_records(raw_records).persist(StorageLevel.MEMORY_AND_DISK)
    deduplicated = None
    try:
        input_count = prepared.count()
        rejected = prepared.filter(col("rejection_reason") != "")
        rejects_count = rejected.count()
        valid = prepared.filter(col("rejection_reason") == "")
        deduplicated = valid.dropDuplicates(["event_id"]).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        output_count = deduplicated.count()
        valid_count = valid.count()

        metrics = {
            "input_count": input_count,
            "output_count": output_count,
            "reject_count": rejects_count,
            "duplicate_count": valid_count - output_count,
        }
        print(f"ETL_METRICS {json.dumps(metrics, sort_keys=True)}")

        (
            deduplicated.select(
                "event_id",
                col("event_time_parsed").alias("event_time"),
                col("event_type_normalized").alias("event_type"),
                col("product_id_parsed").alias("product_id"),
                col("category_id_parsed").alias("category_id"),
                col("category_code_normalized").alias("category_code"),
                col("brand_normalized").alias("brand"),
                col("price_parsed").alias("price"),
                col("user_id_parsed").alias("user_id"),
                col("user_session_normalized").alias("user_session"),
                "event_date",
            )
            .write.mode("overwrite")
            .option("compression", "snappy")
            .partitionBy("event_date")
            .parquet(silver_path)
        )
        (
            rejected.select(*RAW_COLUMNS, "_corrupt_record", "rejection_reason")
            .write.mode("overwrite")
            .option("compression", "snappy")
            .parquet(rejects_path)
        )
        return metrics
    finally:
        prepared.unpersist()
        if deduplicated is not None:
            deduplicated.unpersist()


def main() -> None:
    from awsglue.context import GlueContext
    from awsglue.job import Job

    args = getResolvedOptions(
        sys.argv,
        ["JOB_NAME", "BRONZE_S3_PATH", "SILVER_S3_PATH", "REJECTS_S3_PATH"],
    )
    spark = SparkSession.builder.getOrCreate()
    glue_context = GlueContext(spark.sparkContext)
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)
    metrics = run_job(
        glue_context.spark_session,
        args["BRONZE_S3_PATH"],
        args["SILVER_S3_PATH"],
        args["REJECTS_S3_PATH"],
    )
    job.commit()
    print(f"Glue job {args['JOB_NAME']} completed: {json.dumps(metrics)}")


if __name__ == "__main__":
    main()
