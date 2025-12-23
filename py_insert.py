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

# def save_to_snowflake(snow, message):
#     logging.debug('Received multi-record message, splitting by line.')
    
#     # NOTE: Reading sys.stdin inside a function called in a loop is unusual, 
#     # but based on your previous usage (cat ... | python py_insert.py), 
#     # the entire input stream (the 10 lines) is read here.
#     # message = sys.stdin.read() 
#     message = message.replace('}n{', '}\n{')
    
#     # Process each record on its own line
#     for line in message.strip().splitlines():
        
#         # 1. Clean the line
#         clean_line = line.strip() 
        
#         # 2. Add an explicit check to remove the trailing 'n' if it exists
#         if clean_line.endswith('n'):
#             # If the last character is 'n', remove it
#             clean_line = clean_line[:-1]
        
#         if clean_line:
#             try:
#                 # Load one JSON object per line, which should now be clean
#                 record = json.loads(clean_line) 
#                 logging.debug('inserting record to db')
                
#                 # Construct the row tuple (keeping your original logic)
#                 row = (record['txid'],record['rfid'],record["resort"],record["purchase_time"],record["expiration_time"],record['days'],record['name'],json.dumps(record['address']),record['phone'],record['email'],json.dumps(record['emergency_contact']))
                
#                 # Execute the insertion
#                 snow.cursor().execute(
#                     'INSERT INTO LIFT_TICKETS_PY_INSERT ("TXID","RFID","RESORT","PURCHASE_TIME", "EXPIRATION_TIME","DAYS","NAME","ADDRESS","PHONE","EMAIL","EMERGENCY_CONTACT") SELECT ?,?,?,?,?,?,?,PARSE_JSON(?),?,?,PARSE_JSON(?)', 
#                     row
#                 )
#                 logging.debug(f"inserted ticket {record['txid']}")
            
#             except json.JSONDecodeError as e:
#                 logging.error(f"Failed to decode JSON from line: '{line}'. Error: {e}")
#             # NOTE: DO NOT COMMIT INSIDE THE LOOP (it's slow)

#     # ==========================================================
#     # 🎯 STEP 3: COMMIT THE TRANSACTION AFTER ALL INSERTS ARE DONE
#     # ==========================================================
#     try:
#         if snow is not None:
#             snow.commit()
#             logging.info("Successfully committed all inserted records to Snowflake.")
#     except Exception as e:
#         logging.error(f"Failed to commit transaction: {e}")
#         snow.rollback()
        
#     logging.debug("Finished processing records.")
            
    # Note: Ensure snow.commit() is handled either here or in the calling loop.
def save_to_snowflake(cursor, messages):
    message = messages.strip().rstrip('n').strip()
  
    if not message:
            return

    try:
        # Standardize common malformed JSON issues if necessary
        record = json.loads(message)
        
        row = (
            record['txid'], record['rfid'], record["resort"], 
            record["purchase_time"], record["expiration_time"], 
            record['days'], record['name'], json.dumps(record['address']), 
            record['phone'], record['email'], json.dumps(record['emergency_contact'])
        )
        
        cursor.execute(
            'INSERT INTO LIFT_TICKETS_PY_INSERT '
            '("TXID","RFID","RESORT","PURCHASE_TIME", "EXPIRATION_TIME","DAYS","NAME","ADDRESS","PHONE","EMAIL","EMERGENCY_CONTACT") '
            'SELECT ?,?,?,?,?,?,?,PARSE_JSON(?),?,?,PARSE_JSON(?)', 
            row
        )
        logging.info(f"✅ Prepared insert for ticket: {record['txid']}")
    except Exception as e:
        logging.error(f"❌ Error processing line: {e}")

    # records = json.loads(message)
    # for record in records:
    #     logging.debug('inserting record to db')
    #     row = (record['txid'],record['rfid'],record["resort"],record["purchase_time"],record["expiration_time"],record['days'],record['name'],json.dumps(record['address']),record['phone'],record['email'],json.dumps(record['emergency_contact']))
    #     # this dataset has variant records, so utilizing an executemany() is not possible, must insert 1 record at a time
    #     snow.cursor().execute('INSERT INTO LIFT_TICKETS_PY_INSERT ("TXID","RFID","RESORT","PURCHASE_TIME", "EXPIRATION_TIME","DAYS","NAME","ADDRESS","PHONE","EMAIL","EMERGENCY_CONTACT") SELECT ?,?,?,?,?,?,?,PARSE_JSON(?),?,?,PARSE_JSON(?)', row)
    #     logging.debug(f"inserted ticket {record['txid']}")


if __name__ == "__main__":    
    snow = connect_snow()
    cursor = snow.cursor()
    print("Connected to Snowflake")
    for message in sys.stdin:
        if message != 'n':
            save_to_snowflake(cursor, message)
        else:
            break
    snow.close()
    logging.info("Ingest complete")
    
