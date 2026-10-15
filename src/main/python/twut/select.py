from functools import reduce

from pyspark.sql import DataFrame
from pyspark.sql.functions import array_contains, col, desc, explode, lit, max
from pyspark.sql.types import StringType
from pyspark.sql.utils import AnalysisException


def has_column(df: DataFrame, column_name: str) -> bool:
    """Check if a column exists in DataFrame."""
    try:
        df[column_name]
        return True
    except AnalysisException:
        return False


def is_v2_data(df: DataFrame) -> bool:
    """
    Check if the DataFrame contains flattened Twitter v2 data.

    Every flattened v2 tweet has "author_id" and "edit_history_tweet_ids",
    so detection does not depend on the presence of media.
    """
    return any(
        has_column(df, column)
        for column in [
            "author_id",
            "edit_history_tweet_ids",
            "attachments.media",
            "attachments.media_keys",
        ]
    )


def empty_strings(df: DataFrame, *names: str) -> DataFrame:
    """
    Return an empty DataFrame of string columns, used when the field a method
    extracts is absent from the data.
    """
    return df.select(
        *[lit(None).cast(StringType()).alias(name) for name in names]
    ).where(lit(False))


def ids(df: DataFrame) -> DataFrame:
    """Creates a DataFrame of Tweet IDs (v1 "id_str", v2 "id")."""
    if is_v2_data(df):
        return df.select("id")
    else:
        return df.select("id_str")


def language(df: DataFrame) -> DataFrame:
    """
    Creates a DataFrame of the BCP 47 language identifier corresponding
    to the machine-detected language.
    """
    return df.select("lang")


def userInfo(df: DataFrame) -> DataFrame:
    """
    Creates a DataFrame of Twitter User Info.

    Handles both v1 and v2 Twitter data by checking the appropriate user information structures.
    """
    columns_v1 = [
        "user.favourites_count",
        "user.followers_count",
        "user.friends_count",
        "user.id_str",
        "user.location",
        "user.name",
        "user.screen_name",
        "user.statuses_count",
        "user.verified",
    ]
    columns_v2 = [
        "author.favourites_count",
        "author.public_metrics.followers_count",
        "author.public_metrics.following_count",
        "author.id",
        "author.location",
        "author.name",
        "author.username",
        "author.public_metrics.tweet_count",
        "author.verified",
    ]

    existing_columns_v1 = [col for col in columns_v1 if has_column(df, col)]
    existing_columns_v2 = [col for col in columns_v2 if has_column(df, col)]

    if existing_columns_v1:
        return df.select(*existing_columns_v1)
    elif existing_columns_v2:
        return df.select(*existing_columns_v2)
    else:
        raise ValueError(
            'userInfo: no user fields found; expected a v1 "user" or v2 "author" struct'
        )


def text(df: DataFrame) -> DataFrame:
    """
    Creates a DataFrame of Tweet text.

    Handles both v1 and flattened v2 Twitter data; both keep the text in
    top-level "full_text" and/or "text" fields.
    """
    existing_columns = [
        column for column in ["full_text", "text"] if has_column(df, column)
    ]

    if existing_columns:
        return df.select(*existing_columns)
    else:
        raise ValueError('text: no text fields found; expected "full_text" or "text"')


def times(df: DataFrame) -> DataFrame:
    """Creates a DataFrame of Tweet times."""
    return df.select("created_at")


def hashtags(df: DataFrame) -> DataFrame:
    """
    Creates a DataFrame of Hashtags.

    Handles both v1 ("text") and v2 ("tag") hashtag entities.
    """
    for field in ["entities.hashtags.text", "entities.hashtags.tag"]:
        if has_column(df, field):
            return df.select(explode(col(field)).alias("hashtags"))
    return empty_strings(df, "hashtags")


def sources(df: DataFrame) -> DataFrame:
    """Creates a DataFrame of tweet sources."""
    return df.select("source")


def urls(df: DataFrame) -> DataFrame:
    """
    Creates a DataFrame of Urls.

    Each URL entity contributes one row per available form: the t.co "url",
    the "expanded_url", and (if present) the "unshortened_url". The "url_type"
    column says which form each row is.
    """
    frames = [
        df.select(
            explode(col(f"entities.urls.{field}")).alias("url"),
            lit(field).alias("url_type"),
        )
        for field in ["url", "expanded_url", "unshortened_url"]
        if has_column(df, f"entities.urls.{field}")
    ]
    if not frames:
        return empty_strings(df, "url", "url_type")
    return reduce(DataFrame.union, frames)


def _v2_media(df: DataFrame, media_type: str) -> DataFrame:
    """Media items attached to v2 tweets of the given type, in a "media" column."""
    return df.select(explode(col("attachments.media")).alias("media")).filter(
        col("media.type") == media_type
    )


def _v1_media_urls(df: DataFrame, media_type: str, name: str) -> DataFrame:
    """URLs from v1 "extended_entities" media, for tweets containing the given type."""
    if not has_column(df, "extended_entities.media"):
        return empty_strings(df, name)
    return df.where(
        array_contains(col("extended_entities.media.type"), media_type)
    ).select(explode(col("extended_entities.media.media_url_https")).alias(name))


def animatedGifUrls(df: DataFrame) -> DataFrame:
    """
    Creates a DataFrame of Animated GIF URLs.

    For v1 and v2 alike this is the GIF's preview image URL.
    """
    if not is_v2_data(df):
        return _v1_media_urls(df, "animated_gif", "animated_gif_url")
    elif has_column(df, "attachments.media.preview_image_url"):
        return _v2_media(df, "animated_gif").select(
            col("media.preview_image_url").alias("animated_gif_url")
        )
    else:
        return empty_strings(df, "animated_gif_url")


def imageUrls(df: DataFrame) -> DataFrame:
    """Creates a DataFrame of image URLs."""
    if not is_v2_data(df):
        return _v1_media_urls(df, "photo", "image_url")
    elif has_column(df, "attachments.media.url"):
        return _v2_media(df, "photo").select(col("media.url").alias("image_url"))
    else:
        return empty_strings(df, "image_url")


def videoUrls(df: DataFrame) -> DataFrame:
    """
    Creates a DataFrame of video URLs.

    Returns every variant (bit rate / format) URL of each video.
    """
    if not is_v2_data(df):
        if not has_column(df, "extended_entities.media.video_info.variants"):
            return empty_strings(df, "video_url")
        return (
            df.where(array_contains(col("extended_entities.media.type"), "video"))
            .select(
                explode(col("extended_entities.media.video_info.variants")).alias(
                    "variants"
                )
            )
            .select(explode(col("variants.url")).alias("video_url"))
        )
    elif has_column(df, "attachments.media.variants"):
        return _v2_media(df, "video").select(
            explode(col("media.variants.url")).alias("video_url")
        )
    else:
        return empty_strings(df, "video_url")


def mediaUrls(df: DataFrame) -> DataFrame:
    """
    Creates a DataFrame of media URLs (images, videos, animated GIFs).

    Handles both v1 and v2 Twitter data by checking for media in
    the appropriate structures for GIFs, images, and videos.
    """
    animated_gif_urls = animatedGifUrls(df).withColumnRenamed(
        "animated_gif_url", "media_url"
    )

    image_urls = imageUrls(df).withColumnRenamed("image_url", "media_url")
    video_urls = videoUrls(df).withColumnRenamed("video_url", "media_url")

    return image_urls.union(video_urls).union(animated_gif_urls)


def mostRetweeted(df: DataFrame) -> DataFrame:
    """
    Extracts the most retweeted tweet IDs and their counts.

    Handles both Twitter v1 and v2 schemas.
    """
    if is_v2_data(df):
        return (
            df.filter(array_contains(col("referenced_tweets.type"), "retweeted"))
            .select(
                explode(col("referenced_tweets")).alias("referenced"),
                col("public_metrics.retweet_count").alias("retweet_count"),
            )
            .filter(col("referenced.type") == "retweeted")
            .select(col("referenced.id").alias("tweet_id"), col("retweet_count"))
            .groupBy("tweet_id")
            .agg(max("retweet_count").alias("max_retweet_count"))
            .orderBy(desc("max_retweet_count"))
        )
    else:
        return (
            df.filter(col("retweeted_status").isNotNull())
            .select(
                col("retweeted_status.id_str").alias("tweet_id"),
                col("retweeted_status.retweet_count").alias("retweet_count"),
            )
            .groupBy("tweet_id")
            .agg(max("retweet_count").alias("max_retweet_count"))
            .orderBy(desc("max_retweet_count"))
        )
