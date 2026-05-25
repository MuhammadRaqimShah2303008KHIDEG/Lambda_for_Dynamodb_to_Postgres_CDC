import json
import os
import logging
import psycopg2
from boto3.dynamodb.types import TypeDeserializer

logger = logging.getLogger()
logger.setLevel(logging.INFO)

deserializer = TypeDeserializer()

def deserialize(dynamo_item):
    """Convert DynamoDB typed map → plain Python dict."""
    return {k: deserializer.deserialize(v) for k, v in dynamo_item.items()}

def get_db_conn():
    return psycopg2.connect(
        host=os.environ["dev-pub-rds-postgresql.csuhvcvft9gp.ap-southeast-1.rds.amazonaws.com"],
        port=os.environ.get("PG_PORT", 5432),
        dbname=os.environ["postgres"],
        user=os.environ["dynamo_cdc"],
        password=os.environ["ZSobvEg5MbITyQdF"],
    )


def lambda_handler(event, context):
    records_to_upsert = []

    for record in event["Records"]:
        event_name = record["eventName"]  # INSERT | MODIFY | REMOVE
        logger.info(f"Processing {event_name} | eventID={record['eventID']}")

        if event_name in ("INSERT", "MODIFY"):
            item = deserialize(record["dynamodb"]["NewImage"])
            records_to_upsert.append({
                "merchantId":    int(item["merchantId"]),
                "companyTitle":  item.get("companyTitle"),
                "merchant_name": item.get("merchant_name"),
                "status":        int(item.get("status", 0)),
                "cdc_op":        event_name,
            })

        elif event_name == "REMOVE":
            # Intentionally ignored — no deletes in Postgres
            logger.info(f"REMOVE event skipped for merchantId={record['dynamodb']['OldImage'].get('merchantId', {}).get('N', '?')}")

    conn = get_db_conn()
    try:
        with conn.cursor() as cur:
            if records_to_upsert:
                cur.executemany(
                    """
                    INSERT INTO warehouse.cdc_test_table
                        ("merchantId", "companyTitle", merchant_name, status, cdc_op, synced_at)
                    VALUES
                        (%(merchantId)s, %(companyTitle)s, %(merchant_name)s,
                         %(status)s, %(cdc_op)s, NOW())
                    ON CONFLICT ("merchantId") DO UPDATE SET
                        "companyTitle"  = EXCLUDED."companyTitle",
                        merchant_name   = EXCLUDED.merchant_name,
                        status          = EXCLUDED.status,
                        cdc_op          = EXCLUDED.cdc_op,
                        synced_at       = NOW()
                    """,
                    records_to_upsert,
                )
                logger.info(f"Upserted {len(records_to_upsert)} rows")
            else:
                logger.info("No INSERT/MODIFY records in this batch — nothing written")

        conn.commit()
    except Exception as e:
        conn.rollback()
        logger.error(f"DB error: {e}")
        raise
    finally:
        conn.close()

    return f"Processed {len(event['Records'])} records ({len(records_to_upsert)} upserted)."