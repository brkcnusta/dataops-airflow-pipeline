"""Download the dirty dataset and put it, unchanged, in the bronze bucket."""
import hashlib
import os
import urllib.request

import boto3
from botocore.exceptions import ClientError

SOURCE_URL = (
    "https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/"
    "dirty_store_transactions.csv"
)

bucket, key = os.environ["S3_BUCKET"], os.environ["S3_KEY"]
s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT_URL"],
    aws_access_key_id=os.environ["S3_ACCESS_KEY"],
    aws_secret_access_key=os.environ["S3_SECRET_KEY"],
    region_name="us-east-1",
)

with urllib.request.urlopen(SOURCE_URL, timeout=60) as response:
    body = response.read()

try:
    s3.head_bucket(Bucket=bucket)
except ClientError as error:
    if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
        raise
    s3.create_bucket(Bucket=bucket)
    print(f"created bucket {bucket}")

s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="text/csv")
stored = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
if stored != body:
    raise SystemExit("the stored object differs from the downloaded file")
print(f"s3://{bucket}/{key}: {len(stored)} bytes, sha256 {hashlib.sha256(stored).hexdigest()}")
