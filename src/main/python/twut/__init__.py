"""
twut for PySpark.

Importing this module adds twut's methods to PySpark DataFrames. Each method
calls twut's Scala implementation, so the twut JAR must be on Spark's
classpath (pyspark --jars or --packages).
"""

from pyspark.sql import DataFrame

__all__ = ["write_graphml"]

_METHODS = [
    # Tweets.
    "tweets",
    "dedupe",
    # Extraction.
    "ids",
    "language",
    "userInfo",
    "text",
    "times",
    "sources",
    "hashtags",
    "urls",
    "animatedGifUrls",
    "imageUrls",
    "videoUrls",
    "mediaUrls",
    # Interactions.
    "interactions",
    "interactionGraph",
    # Filters.
    "removeSensitive",
    "removeRetweets",
    "removeNonVerified",
    # Rankings.
    "mostRetweeted",
    "mostLiked",
    "mostQuoted",
    "mostActiveUsers",
    "mostMentioned",
    "topDomains",
]


def _jvm(df: DataFrame):
    return df.sparkSession.sparkContext._jvm


def _twut(df: DataFrame):
    """The Scala Twut wrapper for this DataFrame."""
    return _jvm(df).io.archivesunleashed.package.Twut(df._jdf)


def _method(name: str):
    def method(self: DataFrame) -> DataFrame:
        return DataFrame(getattr(_twut(self), name)(), self.sparkSession)

    method.__name__ = name
    method.__doc__ = f"twut's {name}; see the usage guide (docs/usage.md)."
    return method


for _name in _METHODS:
    setattr(DataFrame, _name, _method(_name))


def write_graphml(edges: DataFrame, path: str) -> None:
    """
    Write a graph, such as the result of interactionGraph(), to a GraphML
    file on the driver's local filesystem, replacing any existing file.
    """
    _jvm(edges).io.archivesunleashed.GraphML.write(edges._jdf, path)
