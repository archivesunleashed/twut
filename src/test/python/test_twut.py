import pytest
from pyspark.sql.functions import desc

import twut  # noqa: F401  (adds the twut methods to DataFrame)


def test_ids(tweets):
    ids = [row[0] for row in tweets.ids().orderBy(desc("id_str")).head(3)]
    assert ids == [
        "1201505319286984705",
        "1201505319286755328",
        "1201505319282565121",
    ]


def test_text_columns(tweets):
    columns = tweets.text().columns
    assert "text" in columns
    assert "full_text" not in columns


def test_user_info(tweets):
    row = tweets.userInfo().orderBy(desc("id_str")).head()
    assert row["id_str"] == "973424490934714368"
    assert row["screen_name"] == "isao777sp2"


def test_hashtags(tweets):
    assert tweets.hashtags().head()[0] == "安元江口と夜あそび"


def test_media_urls(big_tweets):
    assert big_tweets.mediaUrls().head()[0] == (
        "https://pbs.twimg.com/media/EKjNNRFXsAANHyQ.jpg"
    )


def test_remove_sensitive(big_tweets):
    assert big_tweets.count() == 500
    assert big_tweets.removeSensitive().count() == 480


def test_remove_retweets(big_tweets):
    assert big_tweets.removeRetweets().count() == 230


def test_remove_non_verified(big_tweets):
    assert big_tweets.removeNonVerified().count() == 5


def test_ids_v2(v2_tweets):
    assert v2_tweets.ids().orderBy(desc("id")).head()[0] == "1585991631823683588"


def test_user_info_v2(v2_tweets):
    columns = v2_tweets.userInfo().columns
    assert {"id", "username", "verified"} <= set(columns)


def test_text_v2(v2_tweets):
    assert v2_tweets.text().columns == ["text"]


def test_media_urls_v2(v2_tweets):
    urls = [row[0] for row in v2_tweets.mediaUrls().collect()]
    assert urls == ["https://pbs.twimg.com/media/FgJqofEXEAAdQgA.jpg"]


def test_remove_retweets_v2(v2_tweets):
    assert v2_tweets.removeRetweets().count() == 2
    # v2 detection must not depend on media being present.
    assert v2_tweets.drop("attachments").removeRetweets().count() == 2


def test_remove_sensitive_v2(v2_tweets):
    assert v2_tweets.removeSensitive().count() == 10


def test_remove_non_verified_v2(v2_tweets):
    assert v2_tweets.removeNonVerified().count() == 0


def test_media_urls_by_type_v2(v2_media):
    assert [row[0] for row in v2_media.videoUrls().collect()] == [
        "https://example.com/media/video2_480.mp4",
        "https://example.com/media/video2.m3u8",
    ]
    assert [row[0] for row in v2_media.animatedGifUrls().collect()] == [
        "https://example.com/media/gif3_thumb.jpg"
    ]
    assert [row[0] for row in v2_media.imageUrls().collect()] == [
        "https://example.com/media/photo1.jpg"
    ]
    assert v2_media.mediaUrls().count() == 4


def test_missing_fields_return_empty(tweets, v2_media):
    v1 = tweets.drop("entities", "extended_entities")
    assert v1.hashtags().columns == ["hashtags"]
    assert v1.hashtags().count() == 0
    assert v1.urls().columns == ["url", "url_type"]
    assert v1.urls().count() == 0
    assert v1.mediaUrls().count() == 0
    assert v2_media.hashtags().count() == 0
    assert v2_media.drop("attachments").mediaUrls().count() == 0


def test_urls_have_type(tweets):
    rows = tweets.urls().head(2)
    assert [row["url_type"] for row in rows] == ["url", "expanded_url"]
    assert rows[0]["url"] == "https://t.co/hONLvNozJg"


def test_missing_text_and_user_fields_raise(tweets):
    with pytest.raises(ValueError):
        tweets.drop("text", "full_text").text()
    with pytest.raises(ValueError):
        tweets.drop("user").userInfo()
