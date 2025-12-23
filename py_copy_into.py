import os, sys, logging
import json
import uuid
import snowflake.connector
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import tempfile

from dotenv import load_dotenv
from cryptography.hazmat.primitives import serialization

load_dotenv()
logging.basicConfig(level=logging.WARN)


def connect_snow():
    # Set the path to your key file (adjust the path as needed)
    # private_key = "-----BEGIN PRIVATE KEY-----n" + os.getenv("PRIVATE_KEY") + "n-----END PRIVATE KEY-----n)"
    KEY_FILE_PATH = "snowflake_key.pem"
    try:
        key_data = ''
        with open(KEY_FILE_PATH) as f:
            for line in f.readlines():
                key_data += line.strip()
    except FileNotFoundError:
        print(f"Error: Private key file not found at {KEY_FILE_PATH}")
        return None
    p_key = serialization.load_pem_private_key(
        bytes(key_data, 'utf-8'),
        password=None,
    )
    
    
    pkb = p_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption())
    
    return snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        private_key=pkb,
        role="INGEST_KAFKA_ROLE",
        database="INGEST_KAFKA_DB",
        schema="INGEST_KAFKA_SCHEMA",
        warehouse="INGEST_KAFKA_WH",
        session_parameters={'QUERY_TAG': 'py-insert'}, 
    )

def save_to_snowflake(snow, batch, temp_dir):
    logging.debug("inserting batch to db")
    pandas_df = pd.DataFrame(
        batch,
        columns=[
            "TXID",
            "RFID",
            "RESORT",
            "PURCHASE_TIME",
            "EXPIRATION_TIME",
            "DAYS",
            "NAME",
            "ADDRESS",
            "PHONE",
            "EMAIL",
            "EMERGENCY_CONTACT",
        ],
    )
    arrow_table = pa.Table.from_pandas(pandas_df)
    out_path = f"{temp_dir.name}/{str(uuid.uuid1())}.parquet"
    pq.write_table(arrow_table, out_path, use_dictionary=False, compression="SNAPPY")
    snow.cursor().execute(
        "PUT 'file://{0}' @%LIFT_TICKETS_PY_COPY_INTO".format(out_path)
    )
    os.unlink(out_path)
    snow.cursor().execute(
        "COPY INTO LIFT_TICKETS_PY_COPY_INTO FILE_FORMAT=(TYPE='PARQUET') MATCH_BY_COLUMN_NAME=CASE_SENSITIVE PURGE=TRUE"
    )
    logging.debug(f"inserted {len(batch)} tickets")


if __name__ == "__main__":
    args = sys.argv[1:]
    batch_size = int(args[0])
    snow = connect_snow()
    print("Connected to Snowflake")
    batch = []
    temp_dir = tempfile.TemporaryDirectory()
    messages_old =sys.stdin.read()
    messages=messages_old.replace('}n{', '}\n{')
    for message in messages.strip().splitlines():
        clean_message = message.strip()
        if clean_message.endswith('n'):
            clean_message = clean_message[:-1]
        if clean_message:
            try:
                record = json.loads(clean_message)
                batch.append(
                    (
                        record["txid"],
                        record["rfid"],
                        record["resort"],
                        record["purchase_time"],
                        record["expiration_time"],
                        record["days"],
                        record["name"],
                        record["address"],
                        record["phone"],
                        record["email"],
                        record["emergency_contact"],
                    )
                )
                if len(batch) == batch_size:
                    save_to_snowflake(snow, batch, temp_dir)
                    batch = []
            except json.JSONDecodeError as e:
                logging.error(f"Failed to decode JSON from message: '{message}'. Error: {e}")

    temp_dir.cleanup()
    snow.close()
    logging.info("Ingest complete")


