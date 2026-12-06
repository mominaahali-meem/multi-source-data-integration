import os
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine

load_dotenv()

user = os.getenv("POSTGRES_USER")
password = os.getenv("POSTGRES_PASSWORD")
db = os.getenv("POSTGRES_DB")
host = os.getenv("POSTGRES_HOST", "localhost")
port = os.getenv("POSTGRES_PORT", "5433")

# URL-encode the password in case it has special characters like @
from urllib.parse import quote_plus
engine = create_engine(
    f"postgresql+psycopg2://{user}:{quote_plus(password)}@{host}:{port}/{db}"
)

tables = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
}

for table, file in tables.items():
    df = pd.read_csv(f"data/{file}")
    df.to_sql(table, engine, if_exists="replace", index=False)
    print(f"Loaded {len(df)} rows into {table}")