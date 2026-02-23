import boto3
import json
from datetime import datetime
from botocore.exceptions import ClientError

# DynamoDB
ddb = boto3.client("dynamodb")
DATA_TABLE = "1meter_data"
STATE_TABLE = "meter_last_seen"
MIN_INTERVAL_MINUTES = 15

# S3
s3 = boto3.client("s3")
BUCKET_NAME = "1meterdatacopy"
OBJECT_NAME = "1meter_data_s3_copy.json"


def parse_to_minutes(timestr):
    dt = datetime.strptime(timestr, "%Y%m%d%H%M")
    return int(dt.timestamp() // 60)


def append_to_s3(record):
    """
    Append a new record to an existing JSON array in S3.
    If the object does not exist, create a new JSON array.
    """
    try:
        # Try to get the existing object
        response = s3.get_object(Bucket=BUCKET_NAME, Key=OBJECT_NAME)
        existing_data = response['Body'].read().decode('utf-8')
        if existing_data:
            data_list = json.loads(existing_data)
        else:
            data_list = []
    except ClientError as e:
        # If the object does not exist, start with an empty list
        if e.response['Error']['Code'] == 'NoSuchKey':
            data_list = []
        else:
            raise e

    # Append new record
    data_list.append(record)

    # Write back to S3
    s3.put_object(Bucket=BUCKET_NAME, Key=OBJECT_NAME, Body=json.dumps(data_list))
    print("Record appended to S3")


def lambda_handler(event, context):
    payload = event
    time_str = payload["Time"]
    topic = event["mqttTopic"]
    meter_id = topic.split("/")[1]

    incoming_minutes = parse_to_minutes(time_str)

    # Get last accepted timestamp
    last = ddb.get_item(
        TableName=STATE_TABLE,
        Key={"meterId": {"S": meter_id}}
    )

    allow = False

    if "Item" not in last:
        allow = True
    else:
        item = last["Item"]
        print("STATE ITEM:", json.dumps(item, default=str))

        if "lastAcceptedTime" in item:
            last_time_str = item["lastAcceptedTime"]["S"]
            last_minutes = parse_to_minutes(last_time_str)

        elif "lastAcceptedMinutes" in item:
            last_minutes = int(item["lastAcceptedMinutes"]["N"])
            print("Old schema detected → auto-migrating")

        else:
            print("Unknown schema:", item)
            return {"status": "error"}

        if incoming_minutes - last_minutes >= MIN_INTERVAL_MINUTES:
            allow = True

    if not allow:
        print("Rejected duplicate or too-soon message")
        return {"status": "discarded"}
        
    # Prepare DynamoDB item
    item = {
        "meterId": {"S": meter_id},
        "Time": {"S": time_str}
    }

    for k, v in payload.items():
        if k not in ["Time", "mqttTopic"]:
            item[k] = {"S": str(v)}

    print("Writing state item:", {
        "meterId": meter_id,
        "lastAcceptedTime": time_str
    })

    # Write to DynamoDB
    ddb.transact_write_items(
    TransactItems=[
        {
            "Put": {
                "TableName": DATA_TABLE,
                "Item": item
            }
        },
        {
            "Put": {
                "TableName": STATE_TABLE,
                "Item": {
                    "meterId": {"S": meter_id},
                    "lastAcceptedTime": {"S": time_str},
                    "Relay": {"S": str(payload.get("Relay", "0"))},
                    "EnergyActive": {"S": str(payload.get("EnergyActive", "0"))}
                }
            }
        }
    ]
    )

    print("Accepted message")

    # Append to S3
    # Convert DynamoDB item to plain JSON for S3
    s3_record = {k: list(v.values())[0] for k, v in item.items()}
    append_to_s3(s3_record)

    return {"status": "inserted"}
