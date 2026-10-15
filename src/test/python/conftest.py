import os
import sys

import pytest
from pyspark.sql import SparkSession

sys.path.insert(
    0, os.path.join(os.path.dirname(__file__), "..", "..", "main", "python")
)

RESOURCES = os.path.join(os.path.dirname(__file__), "..", "resources")


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("twut-python-test")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def tweets(spark):
    return spark.read.json(os.path.join(RESOURCES, "10-sample.jsonl"))


@pytest.fixture(scope="session")
def big_tweets(spark):
    return spark.read.json(os.path.join(RESOURCES, "500-sample.jsonl"))


@pytest.fixture(scope="session")
def v2_tweets(spark):
    return spark.read.json(os.path.join(RESOURCES, "10-v2-sample.jsonl"))


@pytest.fixture(scope="session")
def v2_media(spark):
    return spark.read.json(os.path.join(RESOURCES, "v2-media-sample.jsonl"))
