# twut usage

twut adds Twitter-specific methods to Spark DataFrames. Load your tweets with
`spark.read.json`, then call methods such as `ids`, `hashtags`, or
`removeRetweets` directly on the DataFrame.

- [Before you start](#before-you-start)
  - [Supported data](#supported-data)
  - [Loading data](#loading-data)
  - [Scala and Python syntax](#scala-and-python-syntax)
  - [Method reference](#method-reference)
- [Extract tweet data](#extract-tweet-data)
  - [Tweet IDs](#tweet-ids)
  - [Language](#language)
  - [User information](#user-information)
  - [Text](#text)
  - [Times](#times)
  - [Sources](#sources)
  - [Hashtags](#hashtags)
  - [URLs](#urls)
- [Extract media URLs](#extract-media-urls)
  - [Image URLs](#image-urls)
  - [Video URLs](#video-urls)
  - [Animated GIF URLs](#animated-gif-urls)
  - [All media URLs](#all-media-urls)
- [Filter tweets](#filter-tweets)
  - [Remove retweets](#remove-retweets)
  - [Remove sensitive tweets](#remove-sensitive-tweets)
  - [Remove tweets from non-verified users](#remove-tweets-from-non-verified-users)
- [Most retweeted tweets](#most-retweeted-tweets)
- [When fields are missing](#when-fields-are-missing)
- [Work with results](#work-with-results)
- [Upgrading from 1.1.0](#upgrading-from-110)

## Before you start

### Supported data

twut reads line-oriented JSON: one tweet per line.

- **Twitter API v1.1**: tweets as returned by the v1.1 API, for example
  collected with [twarc](https://twarc-project.readthedocs.io/).
- **Twitter API v2**: _flattened_ tweets, one tweet per line with its author,
  media, and referenced tweets merged in. Produce these with
  `twarc2 flatten results.jsonl tweets.jsonl`. The raw v2 API response
  format (pages with a `data` array) is not supported; flatten it first.

You don't need to tell twut which version you have. It detects v2 data by
looking for the `author_id` or `edit_history_tweet_ids` fields, and every
method adapts. Where v1.1 and v2 name a field differently, twut keeps the
API's own column names, so results from v2 data may have different column
names from v1.1 (for example `id` instead of `id_str`).

The examples below use the sample files in `src/test/resources/`:
`10-sample.jsonl` and `500-sample.jsonl` (v1.1), and `10-v2-sample.jsonl`
(v2).

### Loading data

Start `spark-shell` or `pyspark` with twut available (see the
[README](../README.md#getting-started)), then:

```scala
import io.archivesunleashed._

val df = spark.read.json("src/test/resources/10-sample.jsonl")
```

```python
from twut import *

df = spark.read.json("src/test/resources/10-sample.jsonl")
```

`spark.read.json` accepts a single file, a directory, or a glob such as
`"tweets/*.jsonl.gz"`, and reads gzipped files directly.

### Scala and Python syntax

The methods are the same in both languages. In Scala you call them without
parentheses (`df.ids`); in Python you call them with parentheses
(`df.ids()`). Every method returns a new DataFrame, so you can keep chaining
Spark operations:

```scala
df.removeRetweets.hashtags.groupBy("hashtags").count().orderBy($"count".desc)
```

```python
df.removeRetweets().hashtags().groupBy("hashtags").count().orderBy("count", ascending=False)
```

### Method reference

| Method | Columns returned (v1.1) | Columns returned (v2) |
| --- | --- | --- |
| `ids` | `id_str` | `id` |
| `language` | `lang` | `lang` |
| `userInfo` | `favourites_count`, `followers_count`, `friends_count`, `id_str`, `location`, `name`, `screen_name`, `statuses_count`, `verified` | `followers_count`, `following_count`, `id`, `location`, `name`, `username`, `tweet_count`, `verified` |
| `text` | `full_text` and/or `text` | `text` |
| `times` | `created_at` | `created_at` |
| `sources` | `source` | `source` |
| `hashtags` | `hashtags` | `hashtags` |
| `urls` | `url`, `url_type` | `url`, `url_type` |
| `imageUrls` | `image_url` | `image_url` |
| `videoUrls` | `video_url` | `video_url` |
| `animatedGifUrls` | `animated_gif_url` | `animated_gif_url` |
| `mediaUrls` | `media_url` | `media_url` |
| `mostRetweeted` | `tweet_id`, `max_retweet_count` | `tweet_id`, `max_retweet_count` |
| `removeRetweets` | all columns; retweets removed | all columns; retweets removed |
| `removeSensitive` | all columns; sensitive tweets removed | all columns; sensitive tweets removed |
| `removeNonVerified` | all columns; verified users only | all columns; verified users only |

## Extract tweet data

### Tweet IDs

One row per tweet, with the tweet's ID as a string (`id_str` for v1.1, `id`
for v2).

```scala
df.ids.show(3, false)
```

```python
df.ids().show(3, False)
```

```
+-------------------+
|id_str             |
+-------------------+
|1201505319257403392|
|1201505319282565121|
|1201505319257608197|
+-------------------+
```

### Language

One row per tweet, with the [BCP 47](https://tools.ietf.org/html/bcp47)
identifier of the language Twitter detected.

```scala
df.language.show(3, false)
```

```python
df.language().show(3, False)
```

```
+----+
|lang|
+----+
|tl  |
|ja  |
|ar  |
+----+
```

### User information

One row per tweet, with details of the account that posted it. The columns
differ between v1.1 and v2; see the [method reference](#method-reference).

```scala
df.userInfo.show(2, false)
```

```python
df.userInfo().show(2, False)
```

```
+----------------+---------------+-------------+-------------------+--------+-------------------+------------+--------------+--------+
|favourites_count|followers_count|friends_count|id_str             |location|name               |screen_name |statuses_count|verified|
+----------------+---------------+-------------+-------------------+--------+-------------------+------------+--------------+--------+
|8302            |101            |133          |1027887558032732161|nct🌱   |车美               |M_chemei    |3720          |false   |
|2552            |73             |218          |2548066344         |NULL    |ひーこ☆禿げても愛せ|heeko_gr_029|15830         |false   |
+----------------+---------------+-------------+-------------------+--------+-------------------+------------+--------------+--------+
```

If the data has neither a v1.1 `user` nor a v2 `author` field, `userInfo`
raises an error.

### Text

One row per tweet, with its text. v1.1 data collected in extended mode has
both `full_text` and `text`; twut returns whichever of the two are present.

```scala
df.text.show(3, false)
```

```python
df.text().show(3, False)
```

```
+---------------------------------+
|text                             |
+---------------------------------+
|Baket ang pogi mo???             |
|今日すげぇな！#安元江口と夜あそび|
|@flower_1901 عسى الله يوفقنا 🙏🏻|
+---------------------------------+
```

If neither field is present, `text` raises an error.

### Times

One row per tweet, with when it was posted, as the string Twitter provides.
v1.1 uses the form `Mon Dec 02 14:16:05 +0000 2019`; v2 uses ISO 8601
(`2022-10-28T13:47:25.000Z`).

```scala
df.times.show(3, false)
```

```python
df.times().show(3, False)
```

```
+------------------------------+
|created_at                    |
+------------------------------+
|Mon Dec 02 14:16:05 +0000 2019|
|Mon Dec 02 14:16:05 +0000 2019|
|Mon Dec 02 14:16:05 +0000 2019|
+------------------------------+
```

To work with these as timestamps, convert them with Spark's `to_timestamp`.
For v1.1 the pattern is `"EEE MMM dd HH:mm:ss Z yyyy"`.

### Sources

One row per tweet, with the client used to post it, as an HTML link.

```scala
df.sources.show(3, false)
```

```python
df.sources().show(3, False)
```

```
+------------------------------------------------------------------------------------+
|source                                                                              |
+------------------------------------------------------------------------------------+
|<a href="http://twitter.com/download/android" rel="nofollow">Twitter for Android</a>|
|<a href="http://twitter.com/download/android" rel="nofollow">Twitter for Android</a>|
|<a href="http://twitter.com/download/iphone" rel="nofollow">Twitter for iPhone</a>  |
+------------------------------------------------------------------------------------+
```

### Hashtags

One row per hashtag use, without the `#`. A tweet with three hashtags gives
three rows; a tweet with none gives no rows.

```scala
val big = spark.read.json("src/test/resources/500-sample.jsonl")
big.hashtags.show(5, false)
```

```python
big = spark.read.json("src/test/resources/500-sample.jsonl")
big.hashtags().show(5, False)
```

```
+------------------------+
|hashtags                |
+------------------------+
|安元江口と夜あそび      |
|DavidoDidntCum          |
|DEMoniocratas           |
|もっとホットなクリスマス|
|Tenerife                |
+------------------------+
```

To count the most common hashtags:

```scala
big.hashtags.groupBy("hashtags").count().orderBy($"count".desc).show(10, false)
```

```python
big.hashtags().groupBy("hashtags").count().orderBy("count", ascending=False).show(10, False)
```

### URLs

One row per form of each linked URL. `url_type` says which form the row is:

- `url`: the shortened `t.co` link as it appears in the tweet.
- `expanded_url`: the original link the `t.co` link points to.
- `unshortened_url`: the fully resolved link, only when your data includes
  it (for example, added by twarc's `unshorten.py` utility).

```scala
df.urls.show(4, false)
```

```python
df.urls().show(4, False)
```

```
+-----------------------------------------------------------+------------+
|url                                                        |url_type    |
+-----------------------------------------------------------+------------+
|https://t.co/hONLvNozJg                                    |url         |
|https://twitter.com/komsakaddams/status/1198868305668296705|expanded_url|
+-----------------------------------------------------------+------------+
```

Usually you want only one form. For example, to get just the expanded links:

```scala
df.urls.where($"url_type" === "expanded_url").select("url")
```

```python
df.urls().where("url_type = 'expanded_url'").select("url")
```

## Extract media URLs

These examples use `500-sample.jsonl`, which has more media.

```scala
val big = spark.read.json("src/test/resources/500-sample.jsonl")
```

```python
big = spark.read.json("src/test/resources/500-sample.jsonl")
```

### Image URLs

One row per attached photo.

```scala
big.imageUrls.show(3, false)
```

```python
big.imageUrls().show(3, False)
```

```
+-----------------------------------------------+
|image_url                                      |
+-----------------------------------------------+
|https://pbs.twimg.com/media/EKjNNRFXsAANHyQ.jpg|
|https://pbs.twimg.com/media/EKvWq8LXsAE_HhV.jpg|
|https://pbs.twimg.com/media/EKx9va5XUAEKcry.jpg|
+-----------------------------------------------+
```

### Video URLs

One row per _variant_ of each attached video. Twitter stores each video in
several formats and sizes (an `.m3u8` streaming playlist plus one or more
`.mp4` files), so a single video usually gives several rows.

```scala
big.videoUrls.show(4, false)
```

```python
big.videoUrls().show(4, False)
```

```
+---------------------------------------------------------------------------------------------------+
|video_url                                                                                          |
+---------------------------------------------------------------------------------------------------+
|https://video.twimg.com/ext_tw_video/1201113203125583872/pu/pl/mLQJE9rIBSE6DaQ_.m3u8?tag=10        |
|https://video.twimg.com/ext_tw_video/1201113203125583872/pu/vid/460x258/o5wbkNtC_yVBiGvM.mp4?tag=10|
|https://video.twimg.com/ext_tw_video/1200729524045901825/pu/pl/1LRDIgIbWofMDpOa.m3u8?tag=10        |
|https://video.twimg.com/ext_tw_video/1200729524045901825/pu/vid/360x638/KrMl6qgy_8ugHBW-.mp4?tag=10|
+---------------------------------------------------------------------------------------------------+
```

For v2 data, video variants are only present if the `variants` media field
was requested when the tweets were collected.

### Animated GIF URLs

One row per attached animated GIF, with the URL of its preview image (a
still `.jpg`).

```scala
big.animatedGifUrls.show(3, false)
```

```python
big.animatedGifUrls().show(3, False)
```

```
+-----------------------------------------------------------+
|animated_gif_url                                           |
+-----------------------------------------------------------+
|https://pbs.twimg.com/tweet_video_thumb/EKyat33U4AEpVFf.jpg|
|https://pbs.twimg.com/tweet_video_thumb/EKyQ1fAU8AM7r1I.jpg|
|https://pbs.twimg.com/tweet_video_thumb/EKyau1OU8AAD_OZ.jpg|
+-----------------------------------------------------------+
```

### All media URLs

Image, video, and animated GIF URLs together in one `media_url` column: the
rows of `imageUrls`, then `videoUrls`, then `animatedGifUrls`.

```scala
big.mediaUrls.show(3, false)
```

```python
big.mediaUrls().show(3, False)
```

```
+-----------------------------------------------+
|media_url                                      |
+-----------------------------------------------+
|https://pbs.twimg.com/media/EKjNNRFXsAANHyQ.jpg|
|https://pbs.twimg.com/media/EKvWq8LXsAE_HhV.jpg|
|https://pbs.twimg.com/media/EKx9va5XUAEKcry.jpg|
+-----------------------------------------------+
```

## Filter tweets

Filters return the original DataFrame, with all its columns, minus the tweets
they remove. Combine them with each other or with any extraction method:

```scala
big.removeRetweets.removeSensitive.hashtags
```

```python
big.removeRetweets().removeSensitive().hashtags()
```

### Remove retweets

Removes retweets. Quote tweets and replies are kept.

```scala
big.count()                // 500
big.removeRetweets.count() // 230
```

```python
big.count()                   # 500
big.removeRetweets().count()  # 230
```

### Remove sensitive tweets

Removes tweets that Twitter flagged as `possibly_sensitive`, and, for v1.1,
retweets of flagged tweets. Tweets flagged `false`, or without the flag, are
kept.

```scala
big.removeSensitive.count() // 480
```

```python
big.removeSensitive().count()  # 480
```

### Remove tweets from non-verified users

Keeps only tweets from verified accounts.

```scala
big.removeNonVerified.count() // 5
```

```python
big.removeNonVerified().count()  # 5
```

Twitter changed what "verified" means in 2023, when the blue check became
part of a paid subscription. For data collected after that, `verified` may
not mean what you expect.

## Most retweeted tweets

The tweets in your data that were retweeted the most, with the highest
retweet count seen for each, most retweeted first. Only tweets that appear as
retweets in your data are included. The count is Twitter's total at
collection time, so it includes retweets outside your dataset.

```scala
big.mostRetweeted.show(5, false)
```

```python
big.mostRetweeted().show(5, False)
```

```
+-------------------+-----------------+
|tweet_id           |max_retweet_count|
+-------------------+-----------------+
|1201234022145437696|64427            |
|1194600053614112768|58829            |
|1201289894859071489|54409            |
|1200990415089876992|50610            |
|1201113417790058499|49578            |
+-------------------+-----------------+
```

## When fields are missing

Spark builds a DataFrame's columns from the fields that appear in the data,
so a dataset in which no tweet has a hashtag has no hashtag field at all.
twut handles this as follows:

- `hashtags`, `urls`, and the media URL methods return an empty DataFrame
  with the usual columns.
- The filters skip any check whose field is absent. For example,
  `removeRetweets` on data with no retweets returns every tweet.
- `userInfo` and `text` raise an error, because a tweet dataset without user
  or text fields usually means the wrong data was loaded.

## Work with results

`show(n, false)` (Scala) or `show(n, False)` (Python) prints the first `n`
rows without truncating long values. Pass `true`/`True` to truncate them.

To bring rows back to the console, use `head(n)`:

```scala
val firstIds = df.ids.head(3)
// Array([1201505319257403392], [1201505319282565121], [1201505319257608197])
```

```python
first_ids = df.ids().head(3)
# [Row(id_str='1201505319257403392'), Row(id_str='1201505319282565121'), Row(id_str='1201505319257608197')]
```

`collect()` returns _every_ row. On a large dataset that can be more than
your machine's memory, so write large results to disk instead:

```scala
df.hashtags.write.option("header", "true").csv("/path/to/output/")
```

```python
df.hashtags().write.csv("/path/to/output/", header=True)
```

The path is a directory, not a file: Spark writes one part file per
partition. For small results, add `.coalesce(1)` before `.write` to get a
single file.

To keep results for further processing, write Parquet instead. It keeps
column names and types, and Spark in either language can read it back:

```scala
df.hashtags.write.parquet("/path/to/output/")
val hashtags = spark.read.parquet("/path/to/output/")
```

```python
df.hashtags().write.parquet("/path/to/output/")
hashtags = spark.read.parquet("/path/to/output/")
```

## Upgrading from 1.1.0

The next release changes some results:

- `urls` returns two columns, `url` and `url_type`, instead of one.
- `removeSensitive` now keeps tweets flagged `possibly_sensitive: false`.
  Previously it removed them, so it now keeps many more tweets (480 of 500 in
  the sample, up from 246).
- `userInfo` and `text` raise an error when their fields are missing, instead
  of returning an empty DataFrame.
- For v2 data, `ids` returns an `id` column, and `removeRetweets`,
  `removeSensitive`, and `removeNonVerified` work; all four failed before.
  `removeRetweets` keeps quote tweets and replies.
- For v2 data, `videoUrls` returns each video's variant URLs and
  `animatedGifUrls` returns preview image URLs. Both previously returned
  nothing useful.
- twut is now built against Spark 3.5 and needs Java 11 or 17.
