# PySpark S3 CSV Medallion Pipeline

This example reads a sales CSV from S3 and writes Bronze, Silver, and Gold
Parquet datasets back to S3 using the medallion architecture.

## Data contract

The input CSV must have these columns:

| Column | Meaning |
| --- | --- |
| `order_id` | Unique order identifier |
| `customer_id` | Customer identifier |
| `amount` | Order amount |
| `order_date` | Order date in `yyyy-MM-dd` format |

Additional input columns are retained in Bronze and Silver.

## Requirements

- Python 3.9+
- Java 8, 11, or 17
- AWS access to read the input and write the output S3 locations

Install the Python dependency:

```bash
python -m pip install -r requirements.txt
```

The Spark application downloads the matching S3A connector and AWS SDK
dependencies with `spark.jars.packages`. Set up AWS credentials using the
standard AWS credential chain (for example, an IAM role, `AWS_PROFILE`, or
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`). Do not put credentials in
the source code.

## Run

```bash
spark-submit \
  src/medallion_pipeline.py \
  --input s3a://my-input-bucket/sales/sales.csv \
  --output s3a://my-output-bucket/warehouse/sales \
  --region us-east-1
```

The output contains:

```text
warehouse/sales/
  bronze/          # CSV rows retained as strings, with ingestion metadata
  silver/          # Trimmed, typed, deduplicated valid orders
  silver_rejects/  # Rows with missing or invalid required values
  gold/            # Monthly order and revenue metrics by customer
```

Each run overwrites these output datasets, making a full batch rerun
deterministic. Use a new output prefix if you need to retain previous runs.

## Local sample

`data/sample_sales.csv` is a small example of the expected input shape. The
same job can run with local paths for development, for example:

```bash
spark-submit src/medallion_pipeline.py \
  --input file:///absolute/path/to/data/sample_sales.csv \
  --output file:///absolute/path/to/output/sales \
  --region us-east-1
```
