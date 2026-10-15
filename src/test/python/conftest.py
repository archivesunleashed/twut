import glob
import os
import sys

import pytest
from pyspark.sql import SparkSession

ROOT = os.path.join(os.path.dirname(__file__), "..", "..", "..")
sys.path.insert(0, os.path.join(ROOT, "src", "main", "python"))

RESOURCES = os.path.join(ROOT, "src", "test", "resources")


def _twut_jar():
    jars = [
        jar
        for jar in glob.glob(os.path.join(ROOT, "target", "twut-*.jar"))
        if not jar.endswith(("-fatjar.jar", "-javadoc.jar", "-sources.jar"))
    ]
    if not jars:
        pytest.exit("twut JAR not found; run `mvn package` first", returncode=1)
    return jars[0]


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("twut-python-test")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars", _twut_jar())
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
