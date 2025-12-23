import os, sys, logging
import json
import uuid
import snowflake.connector
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import tempfile

from dotenv import load_dotenv
from snowflake.ingest import SimpleIngestManager
from snowflake.ingest import StagedFile

load_dotenv()
from cryptography.hazmat.primitives import serialization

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


def save_to_snowflake(snow, batch, temp_dir, ingest_manager):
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
    file_name = f"{str(uuid.uuid1())}.parquet"
    print(file_name)
    out_path = f"{temp_dir.name}/{file_name}"
    pq.write_table(arrow_table, out_path, use_dictionary=False, compression="SNAPPY")
    # Change this line in your py_snowpipe.py
    snow.cursor().execute("PUT 'file://{0}' @%LIFT_TICKETS_PY_SNOWPIPE".format(out_path))
    os.unlink(out_path)
    # snow.cursor().execute(f"PUT 'file://{out_path}' @LIFT_TICKET_STAGE")
    # # snow.cursor().execute(
    # #     "PUT 'file://{0}' @%LIFT_TICKETS_PY_snowpipe".format(out_path)
    # # )
    # os.unlink(out_path)
    resp = ingest_manager.ingest_files([StagedFile(file_name, None),])
    logging.info(f"response from snowflake for file {file_name}: {resp['responseCode']}")


if __name__ == "__main__":    
    args = sys.argv[1:]
    batch_size = int(args[0]) if len(args) > 0 else 1000
    snow = connect_snow()
    batch = []
    temp_dir = tempfile.TemporaryDirectory()
    # private_key = "-----BEGIN PRIVATE KEY-----n" + os.getenv("PRIVATE_KEY") + "n-----END PRIVATE KEY-----n)"
    
    
# Load Key for Ingest Manager
    with open("snowflake_key.pem", "r") as f:
        raw_key = f.read()
  
    host = os.getenv("SNOWFLAKE_ACCOUNT") + ".snowflakecomputing.com"
    ingest_manager = SimpleIngestManager(account=os.getenv("SNOWFLAKE_ACCOUNT"),
                                         host=host,
                                         user=os.getenv("SNOWFLAKE_USER"),
                                         pipe='INGEST_KAFKA_DB.INGEST_KAFKA_SCHEMA.LIFT_TICKETS_PIPE',
                                         private_key=raw_key)
    decoder = json.JSONDecoder()
    
    print("Connected to Snowflake. Processing Stream...")
# Using sys.stdin.read() to handle mashed-together JSON objects
    raw_input = sys.stdin.read()
    pos = 0
    while pos < len(raw_input):
        # Skip whitespace and the literal 'n' junk
        if raw_input[pos].isspace() or raw_input[pos] == 'n':
            pos += 1
            continue
        try:
            record, index = decoder.raw_decode(raw_input[pos:])
            pos += index
            
            batch.append((
                record['txid'], record['rfid'], record["resort"],
                record["purchase_time"], record["expiration_time"],
                record['days'], record['name'], record['address'],
                record['phone'], record['email'], record['emergency_contact']
            ))
            
            if len(batch) >= batch_size:
                save_to_snowflake(snow, batch, temp_dir, ingest_manager)
                batch = []
        except json.JSONDecodeError:
            pos += 1 # Skip problematic character

    if batch:
        save_to_snowflake(snow, batch, temp_dir, ingest_manager)

    temp_dir.cleanup()
    snow.close()

    # for message in sys.stdin:
    #     if message != 'n':
    #         record = json.loads(message)
    #         batch.append((record['txid'],record['rfid'],record["resort"],record["purchase_time"],record["expiration_time"],record['days'],record['name'],record['address'],record['phone'],record['email'], record['emergency_contact']))
    #         if len(batch) == batch_size:
    #             save_to_snowflake(snow, batch, temp_dir, ingest_manager)
    #             batch = []
    #     else:
    #         break    
    # if len(batch) > 0:
    #     save_to_snowflake(snow, batch, temp_dir, ingest_manager)
    # temp_dir.cleanup()
    # snow.close()
    # logging.info("Ingest complete")

