
from pyspark import pipelines as dp
from pyspark.sql import functions as F


# ============================================================
# CONFIGURATION
# ============================================================

SOURCE_DIR = "/Volumes/workspace/raw_files/source_files/"

TAXI_FILE = "yellow_tripdata_2024-01.parquet"
USERS_FILE = "users.avro"

DRIVERS_SOURCE = "workspace.bronze.drivers"

SCHEMA_PATH = "/Volumes/workspace/raw_files/source_files/dlt_schemas"


# ============================================================
# BRONZE LAYER
# ============================================================

# BRONZE TAXI

@dp.table(
    name="bronze_taxi",
    comment="Raw taxi trips loaded from Parquet",
    table_properties={
        "delta.feature.timestampNtz": "supported"
    }
)
def bronze_taxi():
    """
    Load raw taxi trip records from a Parquet file using Auto Loader.

    Infer the source schema, preserve the original timestamp_ntz
    data types, and store the data in the Bronze layer.
    """

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{SCHEMA_PATH}/taxi")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("pathGlobFilter", TAXI_FILE)
        .load(SOURCE_DIR)

        # Explicitly preserve the original Parquet timestamp type.
        .withColumn(
            "tpep_pickup_datetime",
            F.col("tpep_pickup_datetime").cast("timestamp_ntz")
        )
        .withColumn(
            "tpep_dropoff_datetime",
            F.col("tpep_dropoff_datetime").cast("timestamp_ntz")
        )
    )


# BRONZE USERS

@dp.table(
    name="bronze_users",
    comment="Raw users loaded from Avro"
)
def bronze_users():
    """
    Load raw user records from an Avro file using Auto Loader.

    Infer the source schema and preserve the original data
    in the Bronze layer without applying transformations.
    """

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "avro")
        .option("cloudFiles.schemaLocation", f"{SCHEMA_PATH}/users")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("pathGlobFilter", USERS_FILE)
        .load(SOURCE_DIR)
    )


# BRONZE DRIVERS
# Reuse drivers already generated with Faker.

@dp.table(
    name="bronze_drivers",
    comment="Raw driver profiles generated using Faker"
)
def bronze_drivers():
    """
    Read previously generated driver profiles from the existing
    Bronze drivers table and select the required columns.
    """

    return (
        spark.readStream
        .table(DRIVERS_SOURCE)
        .select(
            "driver_id",
            "name",
            "car_number",
            "experience",
            "rating",
            "timestamp"
        )
    )


# ============================================================
# SILVER LAYER
# ============================================================

# SILVER TAXI

@dp.table(
    name="silver_taxi",
    comment="Cleaned taxi trips with payment descriptions"
)
@dp.expect_or_drop(
    "valid_passenger_count",
    "passenger_count > 0"
)
@dp.expect_or_drop(
    "valid_trip_distance",
    "trip_distance > 0"
)
@dp.expect_or_drop(
    "valid_fare_amount",
    "fare_amount > 0"
)
def silver_taxi():
    """
    Clean taxi trip records from the Bronze layer.

    Remove records with invalid passenger counts, trip distances,
    or fare amounts. Add payment type descriptions and ingestion
    timestamps, then remove duplicate records.
    """

    return (
        spark.readStream
        .table("bronze_taxi")

        .withColumn(
            "payment_type_description",
            F.when(F.col("payment_type") == 1, "Credit Card")
             .when(F.col("payment_type") == 2, "Cash")
             .otherwise("Other")
        )

        .withColumn(
            "ingest_time",
            F.current_timestamp()
        )

        .dropDuplicates()
    )


# SILVER USERS

@dp.table(
    name="silver_users",
    comment="Cleaned user records"
)
@dp.expect_or_drop(
    "valid_user_name",
    "name IS NOT NULL"
)
def silver_users():
    """
    Clean user records from the Bronze layer.

    Remove records with missing user names, add registration
    dates and ingestion timestamps, and remove duplicates.
    """

    return (
        spark.readStream
        .table("bronze_users")

        .withColumn(
            "registration_date",
            F.current_date()
        )

        .withColumn(
            "ingest_time",
            F.current_timestamp()
        )

        .dropDuplicates()
    )


# SILVER DRIVERS

@dp.table(
    name="silver_drivers",
    comment="Cleaned driver profiles"
)
@dp.expect_or_drop(
    "valid_experience",
    "experience > 0"
)
@dp.expect_or_drop(
    "valid_rating",
    "rating BETWEEN 1.0 AND 5.0"
)
def silver_drivers():
    """
    Clean driver profiles from the Bronze layer.

    Remove records with invalid experience or ratings,
    add ingestion timestamps, and keep unique driver IDs.
    """

    return (
        spark.readStream
        .table("bronze_drivers")

        .withColumn(
            "ingest_time",
            F.current_timestamp()
        )

        .dropDuplicates(["driver_id"])
    )


# ============================================================
# GOLD LAYER
# ============================================================

# GOLD TAXI METRICS

@dp.materialized_view(
    name="gold_taxi_metrics",
    comment="Taxi trips and revenue by pickup location and payment type",
    table_properties={
        "delta.feature.timestampNtz": "supported"
    }
)
def gold_taxi_metrics():
    """
    Calculate taxi trip and revenue metrics from the Silver layer.

    Group records by pickup location and payment type.
    Calculate the total number of trips and total fare revenue.
    """

    return (
        spark.read.table("silver_taxi")

        .groupBy(
            "PULocationID",
            "payment_type_description"
        )

        .agg(
            F.count("*").alias("total_trips"),
            F.round(
                F.sum("fare_amount"),
                2
            ).alias("total_revenue")
        )
    )


# GOLD DRIVER METRICS

@dp.materialized_view(
    name="gold_driver_metrics",
    comment="Driver statistics grouped by experience",
    table_properties={
        "delta.feature.timestampNtz": "supported"
    }
)
def gold_driver_metrics():
    """
    Calculate driver statistics grouped by experience level.

    Count the drivers in each experience group and calculate
    their average rating rounded to two decimal places.
    """

    return (
        spark.read.table("silver_drivers")

        .groupBy("experience")

        .agg(
            F.count("*").alias("drivers_count"),
            F.round(
                F.avg("rating"),
                2
            ).alias("avg_rating")
        )
    )


# GOLD USER METRICS

@dp.materialized_view(
    name="gold_user_metrics",
    comment="Number of users per registration date",
    table_properties={
        "delta.feature.timestampNtz": "supported"
    }
)
def gold_user_metrics():
    """
    Calculate the number of registered users per registration date.

    Read cleaned user records from the Silver layer and
    group them by registration date.
    """

    return (
        spark.read.table("silver_users")

        .groupBy("registration_date")

        .agg(
            F.count("*").alias("users_count")
        )
    )


# ============================================================
# GOLD ENRICHED TRIPS
# ============================================================

@dp.materialized_view(
    name="gold_enriched_trips",
    comment="Taxi trips enriched with driver information",
    table_properties={
        "delta.feature.timestampNtz": "supported"
    }
)
def gold_enriched_trips():
    """
    Enrich taxi trip records with synthetic driver information.

    Generate a deterministic driver ID for each trip using
    a hash of trip attributes. Join taxi records with driver
    profiles and add driver details to each trip.
    """

    taxi_df = spark.read.table("silver_taxi")

    drivers_df = spark.read.table("silver_drivers")

    # Assign a deterministic synthetic driver_id.
    # Faker drivers currently have IDs from 1 to 20.

    taxi_with_driver = taxi_df.withColumn(
        "driver_id",
        (
            F.pmod(
                F.xxhash64(
                    F.col("VendorID"),
                    F.col("tpep_pickup_datetime"),
                    F.col("PULocationID"),
                    F.col("DOLocationID")
                ),
                F.lit(20)
            ) + 1
        ).cast("int")
    )

    # LEFT JOIN trips with driver profiles.

    return (
        taxi_with_driver.alias("t")

        .join(
            drivers_df.alias("d"),
            F.col("t.driver_id") == F.col("d.driver_id"),
            "left"
        )

        .select(
            "t.*",
            F.col("d.name").alias("driver_name"),
            F.col("d.car_number"),
            F.col("d.experience").alias("driver_experience"),
            F.col("d.rating").alias("driver_rating")
        )
    )
