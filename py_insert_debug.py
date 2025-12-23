import os, sys, logging
import json
import snowflake.connector

from dotenv import load_dotenv
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.backends import default_backend

load_dotenv()
logging.basicConfig(level=logging.WARN)
snowflake.connector.paramstyle='qmark'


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


def save_to_snowflake(cursor, message):
        
    row = (
        message['txid'], message['rfid'], message["resort"], 
        message["purchase_time"], message["expiration_time"], 
        message['days'], message['name'], json.dumps(message['address']), 
        message['phone'], message['email'], json.dumps(message['emergency_contact'])
    )
    
    cursor.execute(
        'INSERT INTO LIFT_TICKETS_PY_INSERT '
        '("TXID","RFID","RESORT","PURCHASE_TIME", "EXPIRATION_TIME","DAYS","NAME","ADDRESS","PHONE","EMAIL","EMERGENCY_CONTACT") '
        'SELECT ?,?,?,?,?,?,?,PARSE_JSON(?),?,?,PARSE_JSON(?)', 
        row
    )
 



if __name__ == "__main__":    
    snow = connect_snow()
    cursor = snow.cursor()
    raw_data = sys.stdin.read()
    
    # 1. Pre-clean the literal 'n' characters if they exist
    # 2. Add spaces between mashed objects to help the decoder if needed
    clean_data = raw_data.replace('}n{', '}{').replace('}{', '} {')

    decoder = json.JSONDecoder()
    pos = 0
    count = 0
    
    try:
        while pos < len(clean_data):
            # Skip whitespace/newlines/garbage before an object
            while pos < len(clean_data) and clean_data[pos] not in '{[':
                pos += 1
            
            if pos >= len(clean_data):
                break
                
            try:
                # 'Peel' one JSON object off the string
                record, index = decoder.raw_decode(clean_data[pos:])
                pos += index
                
                save_to_snowflake(cursor, record)
                count += 1
                
                if count % 100 == 0:
                    snow.commit()
                    logging.info(f"Buffered {count} records...")
                    
            except json.JSONDecodeError:
                # If we hit a character we can't decode, skip it and keep going
                pos += 1

        snow.commit()
        print(f"✅ Successfully processed {count} records.")
    except Exception as e:
        snow.rollback()
        logging.error(f"💥 Critical Error: {e}")
    finally:
        cursor.close()
        snow.close()





  
    
