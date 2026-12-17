"""Bronze to clean: read the dirty CSV from object storage, clean it, full-load PostgreSQL.

Runs inside spark_client. Settings come from environment variables (see .env.example).
"""
from __future__ import annotations

import argparse
import io
import logging
import os

import pandas as pd

log = logging.getLogger("clean_transactions")

MONEY = ["mrp", "cp", "discount", "sp"]
KEY = ["store_id", "product_id", "date"]
COLUMNS = ["store_id", "store_location", "product_category", "product_id", *MONEY, "date"]
MISSING = {"", "na", "n/a", "nan", "null", "none", "-", "?"}
UNKNOWN = "Unknown"
# A source this broken is an incident, not something to clean: keep the previous table instead.
MAX_REJECTED_RATIO = 0.10

DDL = """
CREATE TABLE public.clean_data_transactions (
    store_id         text          NOT NULL,
    store_location   text          NOT NULL,
    product_category text          NOT NULL,
    product_id       bigint        NOT NULL,
    mrp              numeric(10,2) NOT NULL CHECK (mrp > 0),
    cp               numeric(10,2) NOT NULL CHECK (cp >= 0),
    discount         numeric(10,2) NOT NULL CHECK (discount >= 0),
    sp               numeric(10,2) NOT NULL CHECK (sp >= 0),
    date             date          NOT NULL,
    PRIMARY KEY (store_id, product_id, date),
    CHECK (abs(mrp - discount - sp) <= 0.01)
)
"""


def _letters_only(values: pd.Series) -> pd.Series:
    """'New York(' -> 'New York'. A value with no letters at all becomes missing."""
    cleaned = (
        values.str.replace(r"[^A-Za-z ]", "", regex=True)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
        .str.title()
    )
    return cleaned.mask(cleaned == "")


def clean(raw: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int]]:
    """Return the clean rows and a count for every rule that was applied.

    `raw` must hold plain strings: read it with dtype=str and keep_default_na=False.
    """
    df = raw.rename(columns=lambda name: name.strip().lower())
    absent = sorted(set(COLUMNS) - set(df.columns))
    if absent:
        raise ValueError(f"columns missing from the source: {absent}")
    df = df[COLUMNS].astype("string").apply(lambda column: column.str.strip())
    df = df.mask(df.apply(lambda column: column.str.lower().isin(MISSING)))
    stats = {"rows_read": len(df), "missing_values_in_source": int(df.isna().sum().sum())}

    # 1. Stray characters
    store_id = df["store_id"].str.upper().str.replace(r"[^A-Z0-9]", "", regex=True)
    df["store_id"] = store_id.where(store_id.str.fullmatch(r"[A-Z]{2}\d{4}").fillna(False))
    for name in ("store_location", "product_category"):
        before = raw.rename(columns=lambda c: c.strip().lower())[name].astype("string")
        df[name] = _letters_only(df[name])
        stats[f"{name}_fixed"] = int((before != df[name]).fillna(False).sum())
    # The ID is 8 digits. The optional last character is noise (A-Z and [ \ ] ^ _ `).
    product_id = df["product_id"].str.extract(r"^([1-9]\d{7})\D*$", expand=False)
    stats["product_id_fixed"] = int((product_id.notna() & (product_id != df["product_id"])).sum())
    df["product_id"] = pd.to_numeric(product_id).astype("Int64")

    # 2. Types: '$29.14' -> 29.14, ISO text -> date. What cannot be parsed becomes missing.
    for name in MONEY:
        number = df[name].str.replace(r"[$,\s]", "", regex=True)
        df[name] = pd.to_numeric(number, errors="coerce").astype("Float64").round(2)
    df["date"] = pd.to_datetime(df["date"], format="%Y-%m-%d", errors="coerce")

    # 3. Missing values: first recover what the other columns determine ...
    missing_before = int(df.isna().sum().sum())
    known = df.dropna(subset=["store_id", "store_location"])
    locations = known.groupby("store_id")["store_location"].agg(lambda s: s.mode().iloc[0])
    df["store_location"] = df["store_location"].fillna(df["store_id"].map(locations))
    df["sp"] = df["sp"].fillna((df["mrp"] - df["discount"]).round(2))
    df["discount"] = df["discount"].fillna((df["mrp"] - df["sp"]).round(2))
    df["mrp"] = df["mrp"].fillna((df["sp"] + df["discount"]).round(2))
    stats["missing_values_recovered"] = missing_before - int(df.isna().sum().sum())
    # ... then label descriptive gaps, and reject rows without a key or an amount.
    for name in ("store_location", "product_category"):
        stats[f"{name}_set_to_unknown"] = int(df[name].isna().sum())
        df[name] = df[name].fillna(UNKNOWN)
    incomplete = df[[*KEY, *MONEY]].isna().any(axis=1)
    stats["rejected_incomplete"] = int(incomplete.sum())
    df = df[~incomplete]

    # 4. Business rules
    valid = (
        (df["mrp"] > 0)
        & (df["cp"] >= 0)
        & (df["discount"] >= 0)
        & (df["sp"] >= 0)
        & ((df["mrp"] - df["discount"] - df["sp"]).abs().round(2) <= 0.01)
    )
    stats["rejected_invalid_amounts"] = int((~valid).sum())
    df = df[valid]

    # 5. Duplicates, after cleaning so that 'Miami' and 'Miami*' count as the same value
    before_dedup = len(df)
    df = df.drop_duplicates()
    stats["duplicates_removed"] = before_dedup - len(df)
    before_key = len(df)
    df = df.drop_duplicates(subset=KEY, keep="last")
    stats["key_conflicts_removed"] = before_key - len(df)

    df["date"] = df["date"].dt.date
    stats["rows_clean"] = len(df)

    rejected = stats["rejected_incomplete"] + stats["rejected_invalid_amounts"]
    if df.empty or rejected > MAX_REJECTED_RATIO * stats["rows_read"]:
        raise ValueError(f"source rejected, table left as it was: {stats}")
    return df.sort_values(KEY).reset_index(drop=True), stats


def read_bronze() -> pd.DataFrame:
    import boto3

    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
    )
    bucket, key = os.environ["S3_BUCKET"], os.environ["S3_KEY"]
    log.info("reading s3://%s/%s", bucket, key)
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    return pd.read_csv(io.BytesIO(body), dtype=str, keep_default_na=False)


def full_load(df: pd.DataFrame, commit: str) -> None:
    """Replace the table in one transaction: readers see the old or the new data, never a mix."""
    import psycopg2

    buffer = io.StringIO()
    df.to_csv(buffer, index=False, header=False)
    buffer.seek(0)
    connection = psycopg2.connect(
        host=os.environ["PG_HOST"],
        port=os.environ["PG_PORT"],
        dbname=os.environ["PG_DATABASE"],
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"],
    )
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute("DROP TABLE IF EXISTS public.clean_data_transactions")
            cursor.execute(DDL)
            cursor.copy_expert(
                f"COPY public.clean_data_transactions ({', '.join(COLUMNS)}) FROM STDIN WITH CSV",
                buffer,
            )
            cursor.execute("SELECT count(*) FROM public.clean_data_transactions")
            loaded = cursor.fetchone()[0]
            if loaded != len(df):
                raise RuntimeError(f"loaded {loaded} rows, expected {len(df)}")
            cursor.execute(
                "COMMENT ON TABLE public.clean_data_transactions IS %s",
                (f"full load by commit {commit}",),
            )
    finally:
        connection.close()
    log.info("loaded %d rows into traindb.public.clean_data_transactions", loaded)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--commit", default="unknown", help="Git commit that is running")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    log.info("running commit %s", args.commit)
    df, stats = clean(read_bronze())
    for rule, count in stats.items():
        log.info("%-34s %d", rule, count)
    full_load(df, args.commit)


if __name__ == "__main__":
    main()
