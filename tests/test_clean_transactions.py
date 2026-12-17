import datetime as dt
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).parents[1] / "app"))
from clean_transactions import clean  # noqa: E402

GOOD = {
    "STORE_ID": "YR7220", "STORE_LOCATION": "New York", "PRODUCT_CATEGORY": "Kitchen",
    "PRODUCT_ID": "12254943", "MRP": "$31", "CP": "$20.77", "DISCOUNT": "$1.86", "SP": "$29.14",
    "Date": "2019-11-26",
}


def frame(*changes: dict, filler: int = 30) -> pd.DataFrame:
    """The changed rows plus valid filler rows, so that the rejected-ratio guard stays quiet."""
    rows = [{**GOOD, **change} for change in changes]
    rows += [{**GOOD, "STORE_ID": "BE1111", "STORE_LOCATION": "Houston",
              "PRODUCT_ID": str(90000000 + i)} for i in range(filler)]
    return pd.DataFrame(rows)


def rows_of(df: pd.DataFrame, store: str = "YR7220") -> pd.DataFrame:
    return df[df.store_id == store]


@pytest.mark.parametrize("dirty", ["New York(", "New York ", 'New York"', " New  York&"])
def test_location_noise_is_removed(dirty):
    df, _ = clean(frame({"STORE_LOCATION": dirty}))
    assert rows_of(df).store_location.tolist() == ["New York"]


@pytest.mark.parametrize("dirty", ["12254943", "12254943T", "12254943^", "12254943\\", "12254943`"])
def test_product_id_suffix_is_removed(dirty):
    df, _ = clean(frame({"PRODUCT_ID": dirty}))
    assert rows_of(df).product_id.tolist() == [12254943]


def test_types():
    row = rows_of(clean(frame({}))[0]).iloc[0]
    assert (row.mrp, row.cp, row.discount, row.sp) == (31, 20.77, 1.86, 29.14)
    assert row.date == dt.date(2019, 11, 26)


def test_duplicates_are_found_after_cleaning():
    df, stats = clean(frame({}, {}, {"STORE_LOCATION": "New York*", "PRODUCT_ID": "12254943A"}))
    assert len(rows_of(df)) == 1
    assert stats["duplicates_removed"] == 2


def test_location_is_recovered_from_the_same_store():
    df, _ = clean(frame({}, {"STORE_LOCATION": "", "PRODUCT_ID": "11111111"}))
    assert rows_of(df).store_location.tolist() == ["New York"] * 2


@pytest.mark.parametrize("column, value", [("SP", 29.14), ("DISCOUNT", 1.86), ("MRP", 31)])
def test_one_missing_amount_is_recomputed(column, value):
    df, _ = clean(frame({column: "NULL"}))
    assert rows_of(df)[column.lower()].tolist() == [value]


def test_missing_category_is_labelled():
    df, _ = clean(frame({"PRODUCT_CATEGORY": "N/A"}))
    assert rows_of(df).product_category.tolist() == ["Unknown"]


@pytest.mark.parametrize("change", [
    {"STORE_ID": ""}, {"PRODUCT_ID": "12"}, {"Date": "2019-13-45"}, {"CP": ""},
    {"MRP": "", "SP": ""}, {"SP": "$99"}, {"DISCOUNT": "$-1", "SP": "$32"},
])
def test_unusable_rows_are_rejected(change):
    df, stats = clean(frame(change))
    assert len(df) == 30
    assert stats["rejected_incomplete"] + stats["rejected_invalid_amounts"] == 1


def test_broken_source_stops_the_load():
    with pytest.raises(ValueError, match="source rejected"):
        clean(frame({"CP": ""}, {"CP": ""}, filler=3))


def test_missing_column_stops_the_load():
    with pytest.raises(ValueError, match="columns missing"):
        clean(frame({}).drop(columns="SP"))
