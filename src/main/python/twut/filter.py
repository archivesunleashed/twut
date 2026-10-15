from pyspark.sql import DataFrame
from pyspark.sql.functions import array_contains, coalesce, col, lit

from twut.select import has_column, is_v2_data


def removeRetweets(df: DataFrame) -> DataFrame:
    """
    Creates a DataFrame that filters out retweets.

    Handles both v1 and v2 Twitter data by checking for the appropriate field
    indicating a retweet. Quotes and replies are kept; only retweets are removed.
    """
    if is_v2_data(df):
        if not has_column(df, "referenced_tweets"):
            return df
        return df.filter(
            col("referenced_tweets").isNull()
            | ~array_contains(col("referenced_tweets.type"), "retweeted")
        )
    elif has_column(df, "retweeted_status"):
        return df.filter(col("retweeted_status").isNull())
    else:
        return df


def removeSensitive(df: DataFrame) -> DataFrame:
    """
    Creates a DataFrame that filters out sensitive tweets.

    A tweet is removed if it, or the tweet it retweets (v1), is flagged
    "possibly_sensitive". Tweets where the flag is false or absent are kept.
    """
    for column in ["possibly_sensitive", "retweeted_status.possibly_sensitive"]:
        if has_column(df, column):
            df = df.filter(~coalesce(col(column), lit(False)))
    return df


def removeNonVerified(df: DataFrame) -> DataFrame:
    """Creates a DataFrame that filters out tweets from non-verified users."""
    if is_v2_data(df):
        return df.filter(col("author.verified") == True)
    else:
        return df.filter(col("user.verified") == True)
