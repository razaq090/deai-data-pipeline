"""
DEAI Data Ingestion Script
-------------------------
• Secure credential handling
• Batch ingestion into MySQL
• Chunked ingestion into MongoDB
• Logging instead of print
• Basic data validation
"""

# -----------------------------
# IMPORT REQUIRED LIBRARIES
# -----------------------------
import os                          # Read environment variables securely
import logging                     # Industry-standard logging
import pandas as pd                # CSV data handling
import mysql.connector             # MySQL connection
from mysql.connector import Error
from pymongo import MongoClient    # MongoDB client

# -----------------------------
# LOGGING CONFIGURATION
# -----------------------------
logging.basicConfig(
    level=logging.INFO,            # INFO level logs
    format="%(asctime)s - %(levelname)s - %(message)s"
)

# -----------------------------
# LOAD ENVIRONMENT VARIABLES
# -----------------------------
MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_DB   = os.getenv("MYSQL_DB")
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASS = os.getenv("MYSQL_PASS")
MYSQL_PORT = int(os.getenv("MYSQL_PORT"))

MONGO_HOST = os.getenv("MONGO_HOST")
MONGO_DB   = os.getenv("MONGO_DB")
MONGO_USER = os.getenv("MONGO_USER")
MONGO_PASS = os.getenv("MONGO_PASS")
MONGO_PORT = int(os.getenv("MONGO_PORT"))

# -----------------------------
# FILE PATHS
# -----------------------------
ORDERS_CSV  = "olist_orders_dataset.csv"
SELLERS_CSV = "olist_sellers_dataset.csv"

# -----------------------------
# MYSQL INGESTION FUNCTION
# -----------------------------
def ingest_orders_mysql(csv_path):
    """
    Ingests order data into MySQL in batches
    """

    try:
        # Create MySQL connection
        conn = mysql.connector.connect(
            host=MYSQL_HOST,
            database=MYSQL_DB,
            user=MYSQL_USER,
            password=MYSQL_PASS,
            port=MYSQL_PORT
        )

        cursor = conn.cursor()
        logging.info("Connected to MySQL")

        # Drop existing table (clean pipeline run)
        cursor.execute("DROP TABLE IF EXISTS olist_orders")

        # Create table with schema
        cursor.execute("""
            CREATE TABLE olist_orders (
                order_id VARCHAR(50) PRIMARY KEY,
                customer_id VARCHAR(50),
                order_status VARCHAR(20),
                order_purchase_timestamp DATETIME,
                order_approved_at DATETIME,
                order_delivered_carrier_date DATETIME,
                order_delivered_customer_date DATETIME,
                order_estimated_delivery_date DATETIME
            )
        """)

        # Index for query performance
        cursor.execute("CREATE INDEX idx_status ON olist_orders(order_status)")

        # Load CSV
        df = pd.read_csv(csv_path)

        # Convert timestamps safely
        for col in df.columns[3:]:
            df[col] = pd.to_datetime(df[col], errors="coerce")

        # Batch size for scalable insertion
        batch_size = 1000

        insert_sql = """
            INSERT INTO olist_orders VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
        """

        # Batch loop
        for i in range(0, len(df), batch_size):
            batch = df.iloc[i:i+batch_size]
            records = [tuple(row) for row in batch.itertuples(index=False)]
            cursor.executemany(insert_sql, records)
            conn.commit()

            logging.info(f"MySQL rows inserted: {i+len(records)}")

    except Error as e:
        logging.error(f"MySQL error: {e}")

    finally:
        if conn.is_connected():
            cursor.close()
            conn.close()
            logging.info("MySQL connection closed")

# -----------------------------
# MONGODB INGESTION FUNCTION
# -----------------------------
def ingest_sellers_mongodb(csv_path):
    """
    Ingests seller data into MongoDB in chunks
    """

    # MongoDB connection string
    uri = f"mongodb://{MONGO_USER}:{MONGO_PASS}@{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}"

    client = MongoClient(uri)
    db = client[MONGO_DB]
    collection = db["sellers_info"]

    # Clear collection for idempotency
    collection.delete_many({})

    df = pd.read_csv(csv_path)

    chunk_size = 1000

    # Chunked insertion (memory-safe)
    for i in range(0, len(df), chunk_size):
        chunk = df.iloc[i:i+chunk_size]
        collection.insert_many(chunk.to_dict("records"))
        logging.info(f"MongoDB documents inserted: {i+len(chunk)}")

    client.close()
    logging.info("MongoDB connection closed")

# -----------------------------
# PIPELINE EXECUTION
# -----------------------------
if __name__ == "__main__":
    ingest_orders_mysql(ORDERS_CSV)
    ingest_sellers_mongodb(SELLERS_CSV)
