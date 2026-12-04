# The API pipeline: extract from the mock API, land raw JSON Lines, load PostgreSQL.
#   python3 api_ingest/api_ingest.py
#
# For each source (orders, customers):
#   1. read the watermark from the control table
#   2. pull only the records updated after it (page by page)
#   3. land the raw records as JSON Lines in raw/api/<source>/dt=<date>/
#   4. check every record with the Pydantic model (bad ones go to stg_api_rejects)
#   5. load the good ones into the stage table and upsert them into the main table
#   6. move the watermark and write a row in etl_run_log

import json
import logging
import os
import sys
from datetime import datetime

from dotenv import load_dotenv
from pydantic import ValidationError

here = os.path.dirname(os.path.abspath(__file__))
project_folder = os.path.join(here, "..")
sys.path.insert(0, here)

import db
from auth import TokenManager
from client import ApiClient
from models import Order, Customer, ORDER_COLUMNS, CUSTOMER_COLUMNS

log = logging.getLogger("api_ingest")
TIME_FORMAT = "%Y-%m-%dT%H:%M:%S"


def setup_logging():
    logs_folder = os.path.join(here, "logs")
    os.makedirs(logs_folder, exist_ok=True)
    log_path = os.path.join(logs_folder, "api_ingest_log_" + datetime.now().strftime("%Y%m%d") + ".txt")
    log.setLevel(logging.INFO)
    log.handlers = []
    for handler in [logging.StreamHandler(), logging.FileHandler(log_path)]:
        handler.setFormatter(logging.Formatter("%(asctime)s  %(levelname)s  %(message)s", "%H:%M:%S"))
        log.addHandler(handler)
    return log_path


def extract(client, name, watermark, raw_path):
    # pull all pages and land every record exactly as received
    os.makedirs(os.path.dirname(raw_path), exist_ok=True)
    records = []
    page = 1
    with open(raw_path, "w") as raw_file:
        while True:
            body = client.get("/" + name, {"updated_after": watermark, "page": page, "page_size": 500})
            for record in body["data"]:
                raw_file.write(json.dumps(record) + "\n")
                records.append(record)
            log.info("%s: page %s of %s done (%s records so far)", name, page, body["total_pages"], len(records))
            if page >= body["total_pages"]:
                break
            page = page + 1
    return records


def error_text(error):
    # "quantity: quantity must be above 0; customer_id: Field required"
    parts = []
    for item in error.errors():
        field = ".".join(str(x) for x in item["loc"])
        parts.append(field + ": " + item["msg"])
    return "; ".join(parts)


def check_records(records, model, columns):
    good_rows = []
    rejects = []
    newest = None
    for record in records:
        try:
            checked = model.model_validate(record)
        except ValidationError as error:
            rejects.append((json.dumps(record), error_text(error)))
            continue
        good_rows.append(tuple(getattr(checked, column) for column in columns))
        if newest is None or checked.updated_at > newest:
            newest = checked.updated_at
    if newest is not None:
        newest = newest.strftime(TIME_FORMAT)
    return good_rows, rejects, newest


def run_source(conn, client, name, run_id):
    if name == "orders":
        model, columns, load = Order, ORDER_COLUMNS, db.load_orders
    else:
        model, columns, load = Customer, CUSTOMER_COLUMNS, db.load_customers

    db.start_run(conn, run_id, name, datetime.now())
    extracted = 0
    loaded = 0
    rejected = 0
    try:
        watermark = db.get_watermark(conn, name)
        log.info("%s: pulling records updated after %s", name, watermark)
        raw_path = os.path.join(project_folder, "raw", "api", name,
                                "dt=" + datetime.now().strftime("%Y-%m-%d"), name + "_" + run_id + ".jsonl")
        records = extract(client, name, watermark, raw_path)
        extracted = len(records)

        good_rows, rejects, newest = check_records(records, model, columns)
        loaded = len(good_rows)
        rejected = len(rejects)

        load(conn, good_rows, rejects, run_id, newest)
        db.finish_run(conn, run_id, name, datetime.now(), extracted, loaded, rejected, "success", None)
        log.info("%s: done. extracted %s, loaded %s, rejected %s, new watermark %s",
                 name, extracted, loaded, rejected, newest if newest else "(unchanged)")
        return True
    except Exception as error:
        conn.rollback()       # nothing from this source is saved, the watermark does not move
        log.error("%s: run FAILED. %s", name, error)
        db.finish_run(conn, run_id, name, datetime.now(), extracted, loaded, rejected, "failed", str(error))
        return False


def main():
    load_dotenv(os.path.join(project_folder, ".env"))
    log_path = setup_logging()
    run_id = "run_" + datetime.now().strftime("%Y%m%d_%H%M%S")
    base_url = os.getenv("API_BASE_URL", "http://localhost:8000")
    log.info("==== %s | API run started | API: %s ====", run_id, base_url)

    try:
        conn = db.connect()
        db.create_tables(conn, os.path.join(project_folder, "sql", "create_tables.sql"))
    except Exception as error:
        log.error("Could not connect to PostgreSQL: %s", error)
        sys.exit(1)

    client = ApiClient(base_url, TokenManager(base_url))
    all_ok = True
    for name in ["orders", "customers"]:
        if not run_source(conn, client, name, run_id):
            all_ok = False
    conn.close()

    log.info("==== %s | API run finished: %s | log file: %s ====", run_id, "OK" if all_ok else "WITH FAILURES", log_path)
    if not all_ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
