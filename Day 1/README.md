# RetailCo Daily Sales ETL

## Problem
RetailCo stores send daily sales files and a store master file in different formats.
Finance wants one clean, validated dataset every morning. Today the files are copied by hand into Excel.

This project is a config-driven Python ETL. It reads the daily files, validates and cleans them,
and writes clean Parquet files plus files of the rejected records.

## Input files (in `data/`)
| File | Content |
|---|---|
| `sales_orders_YYYYMMDD.csv` | India sales |
| `sales_orders_YYYYMMDD.json` | UAE sales, with nested line items |
| `store_master.xlsx` | store_id, country_code, city_name |

## Folder structure
```
Day 1/
├── config.yaml        folders and settings
├── pipeline.py        runs all layers for one date
├── data/              input files
├── ingest/            read the files and save them as CSV
├── validate/          check the rules, split valid and rejected rows
├── transform/         clean, convert types, add city, write Parquet
├── analytics/         dimension and fact tables
├── tests/             pytest tests
├── README.md
└── sample_run_log.txt
```

## How to run
Install the packages once:
```
pip3 install pandas pyyaml openpyxl pyarrow pytest
```

Run all layers for one date (from inside `Day 1`):
```
python3 -m pipeline --date 2026-12-03
```

Or run one layer at a time:
```
python3 ingest/ingest.py
python3 validate/validate.py
python3 transform/transform.py
python3 analytics/analytics.py
```

Run the tests:
```
python3 -m pytest tests -v
```

## The layers

### 1. Ingest
- Reads CSV, JSON (nested items are flattened) and Excel.
- Reads in chunks of 100 rows and saves a checkpoint after every chunk, so a stopped run continues from the next chunk.
- Checks the columns against one schema. Rows with a problem go to `ingest/bad_rows/bad_rows.csv`
  (for example an order with an empty item list, or a wrong number of columns).
- Output: `ingest/ingested_data/` (one sales file per date, plus `store_master.csv`).

### 2. Validate
Rules, checked with SQL:
- order_id, order_date and store_id are not null
- quantity is above 0
- country_code is IN, AE or SA
- store_id exists in the store master
- order_date is not in the future

Output:
- valid rows: `validate/validated_data/`
- rejected rows: `validate/rejected/rejected_rows.csv` (one row can have several reasons in one cell)

### 3. Transform
- Trims spaces and makes country_code uppercase.
- Converts order_date to a date, quantity to a whole number, item_price to a number.
- Adds `city_name` from the store master (joined on store_id + country_code).
- A value that cannot be converted goes to `transform/rejected/transform_rejected_rows.csv`.
- Output: `transform/output/sales_clean_<date>.parquet` and `store_master_clean.parquet`.

### 4. Analytics
Four tables in `analytics/output/`:
| Table | Content |
|---|---|
| `dim_store` | one row per store version (valid_from, valid_to, is_current) |
| `dim_item` | one row per item, latest price |
| `dim_order` | one row per order |
| `fact_sales` | sales with store, city, item details and total_amount (quantity x price) |

- Incremental load with a watermark: only dates after the last loaded date are added.
- A new store adds a row. A changed city closes the old row and adds a new one.

## Re-running (same date twice)
Running the pipeline twice for the same date does not duplicate data.
- Each layer saves a fingerprint (MD5 of the file content) in its `checkpoint.json`.
  If the file did not change, the layer skips it.
- If the file changed, the output of that date is replaced, not added again.
- Files are written to a temporary file first and then renamed, so a stopped run does not leave half-written files.

## Run ID and logs
- Every run has a run ID like `run_20261203_161032`. It is saved as a column in the output files.
- Every layer writes a log file per day in its own `logs/` folder: rows read, rows rejected, rows written,
  and the problem if the run stopped.

## Config
`config.yaml` holds the folder names and the valid country codes.
The schema (column names) is in `ingest/ingest.py`.

## Notes
- The same store_id can appear in more than one country, so stores are matched on store_id + country_code.
- The store master has no date. A changed city is applied from the day the change is seen.
- Not checked: the order_date format in the validate layer. It is checked in the transform layer.
