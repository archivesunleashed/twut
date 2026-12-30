"""
Tests for the Python API.

twut's logic lives in Scala and is tested there; these tests check that the
Python wrapper exposes every method and passes results and errors through.
"""

import pytest
from pyspark.errors import IllegalArgumentException
from pyspark.sql import DataFrame
from pyspark.sql.functions import desc

import twut
from twut import write_graphml


@pytest.mark.parametrize("name", twut._METHODS)
def test_every_method_returns_a_dataframe(big_tweets, v2_tweets, name):
    for df in (big_tweets, v2_tweets):
        assert isinstance(getattr(df, name)(), DataFrame)


def test_ids(tweets):
    ids = [row[0] for row in tweets.ids().orderBy(desc("id_str")).head(3)]
    assert ids == [
        "1201505319286984705",
        "1201505319286755328",
        "1201505319282565121",
    ]


def test_extraction_includes_tweet_id(tweets, v2_tweets):
    assert tweets.hashtags().columns == ["id_str", "hashtags"]
    assert v2_tweets.mediaUrls().columns == ["id", "media_url"]


def test_tweets(big_tweets):
    counts = {
        row["tweet_type"]: row["count"]
        for row in big_tweets.tweets().groupBy("tweet_type").count().collect()
    }
    assert counts == {"original": 105, "retweet": 270, "quote": 22, "reply": 103}


def test_full_text(big_tweets):
    row = big_tweets.text().where("id_str = '1201505319278407681'").head()
    assert len(row["text"]) == 161


def test_times_are_timestamps(tweets):
    assert dict(tweets.times().dtypes)["created_at"] == "timestamp"


def test_filters(big_tweets):
    assert big_tweets.removeSensitive().count() == 480
    assert big_tweets.removeRetweets().count() == 230
    assert big_tweets.removeNonVerified().count() == 5
    assert big_tweets.union(big_tweets).dedupe().count() == 500


def test_rankings(big_tweets):
    assert big_tweets.mostMentioned().head()["screen_name"] == "Harry_Styles"
    assert big_tweets.topDomains().head()["domain"] == "twitter.com"


def test_media_urls_v2(v2_media):
    assert [row["video_url"] for row in v2_media.videoUrls().collect()] == [
        "https://example.com/media/video2_480.mp4",
        "https://example.com/media/video2.m3u8",
    ]


def test_write_graphml(big_tweets, tmp_path):
    path = tmp_path / "graph.graphml"
    graph = big_tweets.interactionGraph()
    write_graphml(graph, str(path))
    xml = path.read_text(encoding="utf-8")
    assert xml.startswith("<?xml")
    assert xml.count("<edge ") == graph.count()


def test_missing_fields_raise(tweets):
    with pytest.raises(IllegalArgumentException):
        tweets.drop("text", "full_text").text()
    with pytest.raises(IllegalArgumentException):
        tweets.drop("user").userInfo()
