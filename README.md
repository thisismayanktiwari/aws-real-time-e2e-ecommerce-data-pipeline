# AWS Real-Time E2E Data Engineering Pipeline

## Overview

This project implements an end-to-end real-time e-commerce data engineering pipeline using AWS. It processes e-commerce behavioral events, transforms raw data into analytics-ready datasets, and enables downstream analysis.

### Data Pipeline Architecture

![E2E Data Pipeline flowchart](./assets/Flowchart%20E2E%20data%20pipeline.jpeg)

## Data Profile

The project uses the **E-commerce Behavior Data from a Multi-Category Store** dataset, which contains customer interaction events collected during April 2020.

The original dataset contains approximately 66.6 million records across nine columns. Due to storage and processing costs, this project uses a randomly selected sample of 25,000 records.

### Dataset Statistics

| Metric | Value |
|---|---:|
| Total records (original dataset) | 66,589,268 |
| Number of columns | 9 |
| File size | 9.27 GB |
| Malformed rows | 0 |
| Project sample size | 25,000 |
| Data coverage | April 1–30, 2020 |

### Event Distribution

The original dataset contains three observed event types:

| Event Type | Records | Percentage |
|---|---:|---:|
| View | 62,353,909 | 93.64% |
| Cart | 3,268,600 | 4.91% |
| Purchase | 966,759 | 1.45% |
| **Total** | **66,589,268** | **100%** |

### Data Quality and Missing Values

| Column | Missing Records | Missing (%) |
|---|---:|---:|
| category_code | 6,755,873 | 10.15% |
| brand | 8,992,487 | 13.50% |
| user_session | 109 | <0.01% |
| All other columns | 0 | 0% |

**Data quality considerations:**
- `brand` and `category_code` contain missing values that may require handling during transformation.
- `user_session` has only 109 missing records.
- All price values are present, with no missing or malformed records reported.

### Price Statistics

| Metric | Value |
|---|---:|
| Valid records | 66,589,268 |
| Mean price | 273.33 |
| Standard deviation | 356.08 |
| Minimum price | 0.00 |
| Maximum price | 2,574.07 |

### Top 5 Brands

| Brand | Event Records |
|---|---:|
| Samsung | 8,001,862 |
| Apple | 3,868,150 |
| Xiaomi | 3,258,618 |
| Huawei | 1,458,298 |
| Defacto | 1,002,111 |

*Note: The statistics above describe the original dataset, not the randomly selected 25,000-record project sample.*

## Dataset Schema

| Column | Description |
|---|---|
| `event_time` | Timestamp indicating when the event occurred (UTC). |
| `event_type` | Type of customer interaction, such as view, cart, remove_from_cart, or purchase. |
| `product_id` | Unique identifier of the product associated with the event. |
| `category_id` | Identifier of the product's category. |
| `category_code` | Product category taxonomy code, when available. May be missing for certain products. |
| `brand` | Lowercase brand name associated with the product. May be missing. |
| `price` | Product price as a floating-point value. |
| `user_id` | Permanent identifier assigned to a user. |
| `user_session` | Temporary identifier for a user's browsing session. Changes when a new session begins after a prolonged pause. |

## Event Types

Each row represents an individual customer interaction with a product.

| Event Type | Description |
|---|---|
| `view` | A user viewed a product. |
| `cart` | A user added a product to their shopping cart. |
| `remove_from_cart` | A user removed a product from their shopping cart. |
| `purchase` | A user purchased a product. |

**Important considerations:**
- A single user session can contain multiple purchase events.
- Multiple purchase events within a session are valid and should not automatically be treated as duplicate transactions.
- Events are associated with users and products, allowing customer behavior and product interactions to be analyzed.

## Data Source

The dataset is publicly available on Kaggle:

[E-commerce Behavior Data from a Multi-Category Store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store/data)

The dataset contains e-commerce behavioral data collected during April 2020 from a large multi-category online store.

Each record represents an event associated with a user and a product. The data was collected through the Open CDP project and made available by [REES46 Marketing Platform](https://rees46.com/).

## Replaying Events in Real Time

`stream-producer/jsonl_realtime_event_simulator.py` replays the sample JSONL events in chronological order. It uses the time gaps in the historical sample to pace events, with the default speed of `1` replaying the source gaps as-is. The simulator updates `event_time` to the current UTC time when each event is emitted.

By default, events are written as JSON Lines to stdout:

```bash
python stream-producer/jsonl_realtime_event_simulator.py
```

Use `--input` to select another JSONL file, `--speed` to adjust the replay rate, or `--max-events` to limit a run. No AWS connection is needed for this stdout mode.

### Kinesis and Firehose Bronze Ingestion

Copy `.env.example` to `.env` in the repository root and set your stream name, AWS region, stream and bucket ARNs, and Firehose role ARN. `.env` is ignored by Git; only the placeholder `.env.example` is committed. The scripts load `.env` automatically, and command-line options override its values.

Use an AWS profile, IAM role, or the standard AWS credential chain when possible. If you choose static credentials, set `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and (for temporary credentials) `AWS_SESSION_TOKEN` in your local `.env`; never put real credentials in `.env.example` or commit `.env`.

Install `boto3` and publish replayed events to an already-created Kinesis Data Stream:

```bash
python -m pip install boto3
python kinesis_firehose/kinesis_stream_producer.py
```

The producer uses `user_session` as the Kinesis partition key, falling back to `user_id` and then `simulator`.

Configure an Amazon Data Firehose delivery stream with the Kinesis stream as its source and an S3 bucket as its destination. The configuration is read from `.env`:

```bash
python kinesis_firehose/create_firehose_delivery_stream.py
```

Both commands also accept their previous command-line options to override `.env` values. The Firehose IAM role must be trusted by Firehose and permitted to read from the Kinesis stream and write to the S3 bucket. Firehose buffers records, compresses them with GZIP, and writes them below `bronze/raw/` in UTC year/month/day/hour folders; delivery errors are written below `bronze/raw/errors/`. After the delivery stream becomes active, Firehose continuously consumes the Kinesis stream and delivers the original records to S3.

### AWS Glue Bronze-to-Silver Transformation

`aws_glue_transformation/transform_bronze_to_silver.py` is an AWS Glue Spark job for the JSON Lines event records delivered to Bronze. Upload the script to an S3 scripts location and configure a Glue Spark job with these job parameters:

| Parameter | Example |
|---|---|
| `--BRONZE_S3_PATH` | `s3://your-bucket/bronze/raw/2020/04/23/` |
| `--SILVER_S3_PATH` | `s3://your-bucket/silver/events/` |
| `--REJECTS_S3_PATH` | `s3://your-bucket/silver/rejects/events/` |

Point Bronze at successful Firehose delivery objects, not the `bronze/raw/errors/` prefix. The job reads newline-delimited JSON (including Firehose GZIP objects), parses the UTC event timestamp, converts IDs to 64-bit integers and price to `decimal(18,2)`, and normalizes event type, category code, and brand strings. Required values are event time, event type, product ID, category ID, price, and user ID; category code, brand, and user session may be blank.

The source has no event ID, so the job creates a deterministic SHA-256 ID from parsed event time, event type, product ID, user ID, and user session, then deduplicates on that ID. It writes accepted events as Snappy-compressed Parquet partitioned by `event_date=YYYY-MM-DD`. Malformed JSON and records with missing or invalid required values are written as Snappy Parquet to the rejects path with a `rejection_reason`. Glue logs an `ETL_METRICS` JSON record containing input, output, rejected, and duplicate counts.

Each run overwrites both output paths. Point the job at the full Bronze input to rebuild a Silver snapshot; use distinct, non-overlapping S3 paths for the Bronze input, Silver output, and rejects output. The Glue job role needs read/list access to Bronze and write access to both output prefixes.

Accepted Silver events are written as Snappy Parquet with the columns `event_id`, `event_time`, `event_type`, `product_id`, `category_id`, `category_code`, `brand`, `price`, `user_id`, and `user_session`, partitioned by `event_date`. Optional category, brand, and session values remain null when missing.

### Amazon Redshift

The `redshift/` scripts create an analytics schema/table and load the Silver Parquet snapshot:

```bash
python -m pip install redshift-connector
python -m redshift.create_tables
python -m redshift.load_tables
```

Redshift statements are stored separately in `redshift/sql/`; the Python scripts substitute the validated object names and configured S3/IAM values before execution.

Set `SILVER_S3_PATH`, the Redshift connection settings, and `REDSHIFT_COPY_ROLE_ARN` in `.env` (see `.env.example`). `REDSHIFT_HOST` is the provisioned cluster or Serverless workgroup endpoint; use a database user/password with permission to create and load tables. Keep the password only in local `.env` or another secret store.

Associate the IAM role named by `REDSHIFT_COPY_ROLE_ARN` with the Redshift cluster or Serverless namespace/workgroup. Its trust policy must allow the appropriate Redshift service principal (`redshift.amazonaws.com` for provisioned clusters, `redshift-serverless.amazonaws.com` for Serverless) to assume the role, and its permissions must allow `s3:ListBucket` on the bucket and `s3:GetObject` on the configured Silver prefix. The AWS identity used to run the scripts also needs permission to connect to Redshift.

The Silver writer omits `event_date` from individual Parquet files because it is encoded in the Hive-style S3 partition path. The Redshift loader reads the Parquet snapshot into a temporary staging table, derives `event_date` from `event_time`, and atomically replaces the analytics table only after a non-empty load succeeds. Re-running the loader rebuilds the table from the full Silver snapshot.

### Amazon Athena

The `athena/` scripts create a Glue Data Catalog database/table over the Silver Parquet files and run analytical queries directly from S3. SQL statements are kept separately in `athena/sql/` and `athena/sql/queries/`; Python handles configuration, parameter substitution, and Athena execution:

```bash
python -m athena.setup_catalog
python -m athena.run_queries daily_events
python -m athena.run_queries daily_revenue --from-date 2020-04-01 --to-date 2020-04-30
python -m athena.run_queries top_products
```

Set `SILVER_S3_PATH`, `AWS_DEFAULT_REGION` (or `AWS_REGION`), and the Athena database, table, workgroup, and results location in `.env` (see `.env.example`). The Athena output prefix must not overlap the Silver prefix. `ATHENA_OUTPUT_S3_PATH` must be writable by the AWS identity used by the scripts; Athena workgroups that enforce a results location may override it.

The scripts use the standard AWS credential chain (for example, `AWS_PROFILE` or an attached IAM role). That identity needs permission to start and read Athena queries, create/update/read Glue Data Catalog databases, tables, and partitions, read/list the Silver S3 prefix, and write/read/list the Athena results prefix. Catalog setup registers `event_date` partitions with `MSCK REPAIR TABLE`; rerun it after new Silver partitions are written. The Athena table reflects the Silver schema and is not copied into Redshift.
