# Analytics layer (star schema)
# Builds 4 tables from the transformed files:
#   dim_store   - one row per store version (history is kept)
#   dim_item    - one row per item (latest price)
#   dim_order   - one row per order
#   fact_sales  - one row per sale, with the details of all three dimensions
# Incremental: only dates after the watermark are loaded.
# Needs pyarrow:  pip3 install pyarrow

import hashlib
import json
import os
import pandas as pd
import yaml
from datetime import datetime

# ---- Folders and config ----
analytics_folder = os.path.dirname(os.path.abspath(__file__))
day_folder = os.path.join(analytics_folder, "..")    # the project folder

with open(os.path.join(day_folder, "config.yaml")) as f:
    config = yaml.safe_load(f)

transformed_folder = os.path.join(day_folder, config["transformed_folder"])
output_folder = os.path.join(day_folder, config["analytics_folder"])
logs_folder = os.path.join(analytics_folder, "logs")
os.makedirs(output_folder, exist_ok=True)
os.makedirs(logs_folder, exist_ok=True)

# ---- Table files and columns ----
dim_store_path = os.path.join(output_folder, "dim_store.parquet")
dim_item_path = os.path.join(output_folder, "dim_item.parquet")
dim_order_path = os.path.join(output_folder, "dim_order.parquet")
fact_sales_path = os.path.join(output_folder, "fact_sales.parquet")
dim_customer_path = os.path.join(output_folder, "dim_customer.parquet")
dim_customer_columns = ["customer_id", "customer_name", "email", "country_code", "city_name", "signup_date", "run_id"]

dim_store_columns = ["store_id", "country_code", "city_name", "valid_from", "valid_to", "is_current", "run_id"]
dim_item_columns = ["item_id", "item_type", "item_category", "item_price", "run_id"]
dim_order_columns = ["order_id", "order_date", "store_id", "country_code", "customer_id", "source",
                     "source_file", "run_id"]
fact_sales_columns = ["order_id", "order_date", "store_id", "country_code", "city_name",
                      "item_id", "item_type", "item_category", "item_price",
                      "quantity", "total_amount", "customer_id", "channel", "source", "source_file", "run_id"]

FIRST_DATE = "1900-01-01"    # valid_from of the stores loaded the very first time
LAST_DATE = "9999-12-31"     # valid_to of a store row that is still current


log_path = os.path.join(logs_folder, "analytics_log_" + datetime.now().strftime("%Y%m%d") + ".txt")


def write_log(message):
    with open(log_path, "a") as f:
        f.write(datetime.now().strftime("%H:%M:%S") + "  " + message + "\n")


# ---- Checkpoint: the watermark and the fingerprints ----
checkpoint_path = os.path.join(analytics_folder, "checkpoint.json")
if os.path.exists(checkpoint_path):
    with open(checkpoint_path) as f:
        checkpoint = json.load(f)
else:
    checkpoint = {"watermark": "", "store_master": "", "files": {}}


def save_checkpoint():
    temp_path = checkpoint_path + ".tmp"
    with open(temp_path, "w") as f:
        json.dump(checkpoint, f, indent=2)
    os.replace(temp_path, checkpoint_path)


def get_fingerprint(path):
    with open(path, "rb") as f:
        return hashlib.md5(f.read()).hexdigest()


def read_table(path, columns):
    # read an existing table, or start with an empty one
    if os.path.exists(path):
        table = pd.read_parquet(path)
        for column in columns:
            if column not in table.columns:
                table[column] = None      # an older file that does not have the new columns yet
        if "source" in columns:
            table["source"] = table["source"].fillna("file")
        return table[columns]
    return pd.DataFrame(columns=columns)


def save_table(table, path):
    temp_path = path + ".tmp"
    table.to_parquet(temp_path, index=False)
    os.replace(temp_path, path)    # the old file stays safe until the new one is complete


# =====================================================================
# Run
# =====================================================================
run_started = datetime.now()
run_id = "run_" + run_started.strftime("%Y%m%d_%H%M%S")
today = run_started.strftime("%Y-%m-%d")
files_done = 0
files_skipped = 0
fact_rows_added = 0
current_work = "starting up"
write_log("==== " + run_id + " | Run started ====")

try:
    import pyarrow    

    # ---------------------------------------------------------------
    # 1. dim_store: add new stores, add a new row when a city changes
    # ---------------------------------------------------------------
    
    current_work = "dim_store"
    store_clean_path = os.path.join(transformed_folder, "store_master_clean.parquet")
    store_fingerprint = get_fingerprint(store_clean_path)

    if checkpoint["store_master"] == store_fingerprint and os.path.exists(dim_store_path):
        print("Skipped (already done): dim_store")
        write_log("Skipped (already done): dim_store")
        dim_store = pd.read_parquet(dim_store_path)
    else:
        dim_store = read_table(dim_store_path, dim_store_columns)
        new_stores = pd.read_parquet(store_clean_path)

        # the rows that are current now, by key
        current_rows = {}
        for index, row in dim_store.iterrows():
            if row["is_current"] == "Y":
                current_rows[row["store_id"] + "|" + row["country_code"]] = index

        rows_to_add = []
        stores_added = 0
        stores_changed = 0
        for row in new_stores.to_dict("records"):
            key = row["store_id"] + "|" + row["country_code"]
            new_row = {"store_id": row["store_id"], "country_code": row["country_code"],
                       "city_name": row["city_name"], "valid_from": today,
                       "valid_to": LAST_DATE, "is_current": "Y", "run_id": run_id}
            if key not in current_rows:
                # a new store: it has no older version, so it is valid from the start
                # (orders of earlier dates can arrive after we first see the store)
                new_row["valid_from"] = FIRST_DATE
                rows_to_add.append(new_row)           # a new store
                stores_added = stores_added + 1
            else:
                index = current_rows[key]
                if dim_store.loc[index, "city_name"] != row["city_name"]:
                    dim_store.loc[index, "valid_to"] = today      # close the old row
                    dim_store.loc[index, "is_current"] = "N"
                    rows_to_add.append(new_row)       # add the new row
                    stores_changed = stores_changed + 1

        if len(rows_to_add) > 0:
            dim_store = pd.concat([dim_store, pd.DataFrame(rows_to_add)], ignore_index=True)
        dim_store = dim_store[dim_store_columns]
        save_table(dim_store, dim_store_path)

        checkpoint["store_master"] = store_fingerprint
        save_checkpoint()
        print("dim_store | new stores:", stores_added, "| changed stores:", stores_changed)
        write_log("Done: dim_store | new stores: " + str(stores_added)
                  + " | changed stores (new row added): " + str(stores_changed)
                  + " | total rows: " + str(len(dim_store)))

    # ---------------------------------------------------------------
    # 2. The sales files: only new dates, or a date whose file changed
    # ---------------------------------------------------------------
    dim_item = read_table(dim_item_path, dim_item_columns)
    dim_order = read_table(dim_order_path, dim_order_columns)
    fact_sales = read_table(fact_sales_path, fact_sales_columns)
    watermark = checkpoint["watermark"]
    new_fingerprints = {}

    sales_files = []
    for file_name in sorted(os.listdir(transformed_folder)):
        if file_name.startswith("sales_clean_") and file_name.endswith(".parquet"):
            sales_files.append(file_name)

    for file_name in sales_files:
        current_work = "reading " + file_name
        file_date = file_name.replace("sales_clean_", "").replace(".parquet", "")
        sales_path = os.path.join(transformed_folder, file_name)
        fingerprint = get_fingerprint(sales_path)

        if file_date > watermark:
            reason = "new date"
        elif checkpoint["files"].get(file_name, {}).get("fingerprint") != fingerprint:
            reason = "old date, file changed"
        else:
            print("Skipped (already done):", file_name)
            write_log("Skipped (already done): " + file_name)
            files_skipped = files_skipped + 1
            continue

        sales = pd.read_parquet(sales_path)
        sales["order_date"] = sales["order_date"].astype(str)
        sales["source_file"] = file_name
        sales["run_id"] = run_id
        sales["source"] = "file"          # the file pipeline has no customer and no channel
        sales["customer_id"] = None
        sales["channel"] = None

        # ---- dim_item: new items are added, a changed price is overwritten ----
        current_work = "dim_item for " + file_name
        items = sales[["item_id", "item_type", "item_category", "item_price", "run_id"]]
        dim_item = pd.concat([dim_item, items], ignore_index=True)
        dim_item = dim_item.drop_duplicates("item_id", keep="last")[dim_item_columns]

        # ---- dim_order: the rows of this file replace the old rows of the same file ----
        current_work = "dim_order for " + file_name
        dim_order = dim_order[dim_order["source_file"] != file_name]
        orders = sales[dim_order_columns]
        dim_order = pd.concat([dim_order, orders], ignore_index=True)

        # ---- fact_sales: join the store version that was current on the order date ----
        current_work = "fact_sales for " + file_name
        fact = sales.drop(columns=["city_name"])
        fact = fact.merge(dim_store[["store_id", "country_code", "city_name", "valid_from", "valid_to"]],
                          on=["store_id", "country_code"], how="left")
        right_version = (fact["order_date"] >= fact["valid_from"]) & (fact["order_date"] < fact["valid_to"])
        no_store = fact["valid_from"].isna()
        fact = fact[right_version | no_store]
        if len(fact) != len(sales):
            raise Exception("The store join changed the number of rows: "
                            + str(len(sales)) + " -> " + str(len(fact)))
        fact["total_amount"] = (fact["quantity"] * fact["item_price"]).round(2)
        fact = fact[fact_sales_columns]

        fact_sales = fact_sales[fact_sales["source_file"] != file_name]
        fact_sales = pd.concat([fact_sales, fact], ignore_index=True)

        new_fingerprints[file_name] = fingerprint
        if file_date > watermark:
            watermark = file_date
        files_done = files_done + 1
        fact_rows_added = fact_rows_added + len(fact)
        print("Loaded:", file_name, "|", reason, "| rows:", len(fact))
        write_log("Done: " + file_name + " (" + reason + ") | fact rows: " + str(len(fact))
                  + " | rows without a city: " + str(int(fact["city_name"].isna().sum())))

    # ---------------------------------------------------------------
    # 2b. API data from PostgreSQL: customers and orders (the file part above does not depend on it)
    # ---------------------------------------------------------------
    api_connected = False
    api_orders_added = 0
    dim_customer = None
    new_api_watermark = checkpoint.get("api_watermark", "")
    if config.get("include_api_data", True):
        current_work = "connecting to PostgreSQL"
        try:
            import psycopg2
            from dotenv import load_dotenv
            load_dotenv(os.path.join(day_folder, ".env"))
            api_connection = psycopg2.connect(
                host=os.getenv("DB_HOST", "localhost"), port=os.getenv("DB_PORT", "5432"),
                dbname=os.getenv("DB_NAME", "retailco"), user=os.getenv("DB_USER", ""),
                password=os.getenv("DB_PASSWORD", ""))
            api_connected = True
        except Exception as error:
            print("Warning: the API data was skipped. PostgreSQL could not be used:", error)
            write_log("Warning: the API data was skipped. PostgreSQL could not be used: " + str(error))

    if api_connected:
        cur = api_connection.cursor()

        # dim_customer: one row per customer, the latest values (no history)
        current_work = "dim_customer"
        cur.execute("SELECT customer_id, customer_name, email, country_code, city_name, signup_date "
                    "FROM customers ORDER BY customer_id")
        dim_customer = pd.DataFrame(cur.fetchall(), columns=dim_customer_columns[:-1])
        dim_customer["signup_date"] = dim_customer["signup_date"].astype(str)
        dim_customer["run_id"] = run_id

        # API orders: only the ones updated after the API watermark
        current_work = "API orders"
        old_watermark = new_api_watermark if new_api_watermark != "" else "1900-01-01 00:00:00"
        cur.execute("SELECT order_id, customer_id, order_date, quantity, country_code, store_id, item_id, "
                    "item_price, status, updated_at, channel FROM orders WHERE updated_at > %s ORDER BY updated_at",
                    (old_watermark,))
        api_orders = pd.DataFrame(cur.fetchall(), columns=["order_id", "customer_id", "order_date", "quantity",
                                  "country_code", "store_id", "item_id", "item_price", "status", "updated_at", "channel"])
        api_connection.close()

        if len(api_orders) > 0:
            api_orders["order_date"] = api_orders["order_date"].astype(str)
            api_orders["item_price"] = api_orders["item_price"].astype(float)
            api_orders["quantity"] = api_orders["quantity"].astype(int)
            new_api_watermark = pd.to_datetime(api_orders["updated_at"]).max().strftime("%Y-%m-%d %H:%M:%S")
            api_orders["source"] = "api"
            api_orders["source_file"] = "api_orders"
            api_orders["run_id"] = run_id

            # same store lookup as the file orders: the store version that was current on the order date
            current_work = "fact_sales for the API orders"
            api_fact = api_orders.merge(dim_store[["store_id", "country_code", "city_name", "valid_from", "valid_to"]],
                                        on=["store_id", "country_code"], how="left")
            right_version = (api_fact["order_date"] >= api_fact["valid_from"]) & (api_fact["order_date"] < api_fact["valid_to"])
            no_store = api_fact["valid_from"].isna()
            api_fact = api_fact[right_version | no_store]
            if len(api_fact) != len(api_orders):
                raise Exception("The store join changed the number of API rows: "
                                + str(len(api_orders)) + " -> " + str(len(api_fact)))
            api_fact = api_fact.merge(dim_item[["item_id", "item_type", "item_category"]], on="item_id", how="left")
            api_fact["total_amount"] = (api_fact["quantity"] * api_fact["item_price"]).round(2)

            # an order that came back with changes replaces its old rows
            changed_ids = set(api_orders["order_id"])
            dim_order = dim_order[~((dim_order["source"] == "api") & dim_order["order_id"].isin(changed_ids))]
            fact_sales = fact_sales[~((fact_sales["source"] == "api") & fact_sales["order_id"].isin(changed_ids))]
            dim_order = pd.concat([dim_order, api_orders[dim_order_columns]], ignore_index=True)
            fact_sales = pd.concat([fact_sales, api_fact[fact_sales_columns]], ignore_index=True)
            api_orders_added = len(api_orders)

        write_log("API data: customers in dim_customer: " + str(len(dim_customer))
                  + " | API orders loaded: " + str(api_orders_added) + " | API watermark: " + new_api_watermark)
        print("API data | customers:", len(dim_customer), "| API orders loaded:", api_orders_added)

    # ---------------------------------------------------------------
    # 3. Save everything, then move the watermark
    # ---------------------------------------------------------------
    if files_done > 0 or api_connected:
        current_work = "saving the tables"
        save_table(dim_item, dim_item_path)
        save_table(dim_order, dim_order_path)
        save_table(fact_sales, fact_sales_path)
        if dim_customer is not None:
            save_table(dim_customer, dim_customer_path)

        # the checkpoint moves only after all the tables are saved
        for file_name in new_fingerprints:
            checkpoint["files"][file_name] = {"fingerprint": new_fingerprints[file_name]}
        checkpoint["watermark"] = watermark
        checkpoint["api_watermark"] = new_api_watermark
        save_checkpoint()

    seconds = round((datetime.now() - run_started).total_seconds())
    write_log("==== " + run_id + " | Run finished OK | files loaded: " + str(files_done)
              + " | files skipped: " + str(files_skipped)
              + " | fact rows added: " + str(fact_rows_added)
              + " | watermark: " + watermark
              + " | time taken: " + str(seconds) + " sec ====")
    print("Finished. Watermark:", watermark, "| Log file:", log_path)

except (Exception, KeyboardInterrupt) as error:
    write_log("==== " + run_id + " | Run STOPPED while working on: " + current_work + " ====")
    write_log("Problem: " + type(error).__name__ + ": " + str(error))
    write_log("Nothing was saved for this run. Run again to continue.")
    raise
