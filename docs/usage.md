# twut usage

twut adds Twitter-specific methods to Spark DataFrames. Load your tweets with
`spark.read.json`, then call methods such as `tweets`, `hashtags`, or
`removeRetweets` directly on the DataFrame.

- [Before you start](#before-you-start)
  - [Supported data](#supported-data)
  - [Loading data](#loading-data)
  - [Scala and Python syntax](#scala-and-python-syntax)
  - [Method reference](#method-reference)
- [The tweets table](#the-tweets-table)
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
- [Interactions and networks](#interactions-and-networks)
  - [Interactions](#interactions)
  - [Interaction graph](#interaction-graph)
  - [Export to Gephi](#export-to-gephi)
- [Filter tweets](#filter-tweets)
  - [Remove duplicates](#remove-duplicates)
  - [Remove retweets](#remove-retweets)
  - [Remove sensitive tweets](#remove-sensitive-tweets)
  - [Remove tweets from non-verified users](#remove-tweets-from-non-verified-users)
- [Rankings](#rankings)
  - [Most retweeted tweets](#most-retweeted-tweets)
  - [Most liked tweets](#most-liked-tweets)
  - [Most quoted tweets](#most-quoted-tweets)
  - [Most active users](#most-active-users)
  - [Most mentioned users](#most-mentioned-users)
  - [Top domains](#top-domains)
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
method adapts.

twut keeps each API's own column names, so results differ slightly between
versions. Most visibly, a tweet's ID is `id_str` in v1.1 and `id` in v2, and
a username is `screen_name` in v1.1 and `username` in v2. The
[method reference](#method-reference) lists the columns for both.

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

Times are shown in Spark's session time zone, which defaults to your
machine's. To see them in UTC, as in these examples, start Spark with
`--conf spark.sql.session.timeZone=UTC`.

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

**Tweets and extraction.** Each of these returns one row per tweet (or per
hashtag, URL, or media item), starting with the tweet's ID.

| Method | Columns (v1.1) | Columns (v2) |
| --- | --- | --- |
| `tweets` | `id_str`, `created_at`, `user_id_str`, `screen_name`, `text`, `lang`, `source`, `tweet_type`, `referenced_tweet_id`, `retweet_count`, `favorite_count`, `reply_count`, `quote_count` | `id`, `created_at`, `author_id`, `username`, `text`, `lang`, `source`, `tweet_type`, `referenced_tweet_id`, `retweet_count`, `like_count`, `reply_count`, `quote_count` |
| `ids` | `id_str` | `id` |
| `language` | `id_str`, `lang` | `id`, `lang` |
| `userInfo` | `id_str`, `favourites_count`, `followers_count`, `friends_count`, `user_id_str`, `location`, `name`, `screen_name`, `statuses_count`, `verified` | `id`, `followers_count`, `following_count`, `author_id`, `location`, `name`, `username`, `tweet_count`, `verified` |
| `text` | `id_str`, `text` | `id`, `text` |
| `times` | `id_str`, `created_at` | `id`, `created_at` |
| `sources` | `id_str`, `source` | `id`, `source` |
| `hashtags` | `id_str`, `hashtags` | `id`, `hashtags` |
| `urls` | `id_str`, `url`, `url_type` | `id`, `url`, `url_type` |
| `imageUrls` | `id_str`, `image_url` | `id`, `image_url` |
| `videoUrls` | `id_str`, `video_url` | `id`, `video_url` |
| `animatedGifUrls` | `id_str`, `animated_gif_url` | `id`, `animated_gif_url` |
| `mediaUrls` | `id_str`, `media_url` | `id`, `media_url` |

**Interactions.**

| Method | Columns (v1.1) | Columns (v2) |
| --- | --- | --- |
| `interactions` | `id_str`, `user_id_str`, `screen_name`, `interaction_type`, `target_user_id_str`, `target_screen_name` | `id`, `author_id`, `username`, `interaction_type`, `target_author_id`, `target_username` |
| `interactionGraph` | `source`, `target`, `interaction_type`, `weight` | same |

**Filters.** These return the original DataFrame, with all its columns,
minus the tweets they remove: `dedupe`, `removeRetweets`, `removeSensitive`,
`removeNonVerified`.

**Rankings.**

| Method | Columns (v1.1) | Columns (v2) |
| --- | --- | --- |
| `mostRetweeted` | `tweet_id`, `max_retweet_count` | same |
| `mostLiked` | `tweet_id`, `max_like_count` | same |
| `mostQuoted` | `tweet_id`, `times_quoted` | same |
| `mostActiveUsers` | `id_str`, `screen_name`, `tweet_count` | `id`, `username`, `tweet_count` |
| `mostMentioned` | `id_str`, `screen_name`, `mention_count` | `id`, `username`, `mention_count` |
| `topDomains` | `domain`, `count` | same |

## The tweets table

`tweets` gives one row per tweet with the fields most analyses need, already
cleaned up. It's a good starting point for your own analysis:

- `text` is the full text. Tweets longer than 140 characters (v1.1) or 280
  characters (v2) are stored truncated with "…" plus the full text elsewhere
  in the data; twut uses the full text. Retweets get `RT @user: ` followed by
  the full text of the retweeted tweet.
- `created_at` is a timestamp, not a string, so you can sort, filter, and
  group by time directly.
- `tweet_type` is `original`, `retweet`, `quote`, or `reply`. A tweet that
  is more than one (such as a quote that's also a reply) gets the first that
  applies in that order.
- `referenced_tweet_id` is the ID of the retweeted, quoted, or replied-to
  tweet, matching `tweet_type`.
- The counts are Twitter's totals at the time the tweet was collected, or
  null if the data doesn't have them. For a v1.1 retweet, `retweet_count` is
  the retweeted tweet's count.

```scala
df.tweets.show(3, false)
```

```python
df.tweets().show(3, False)
```

Some of the columns:

```
+-------------------+-------------------+------------+----------+-------------------+-------------+--------------+
|id_str             |created_at         |screen_name |tweet_type|referenced_tweet_id|retweet_count|favorite_count|
+-------------------+-------------------+------------+----------+-------------------+-------------+--------------+
|1201505319257403392|2019-12-02 14:16:05|M_chemei    |original  |NULL               |0            |0             |
|1201505319282565121|2019-12-02 14:16:05|heeko_gr_029|original  |NULL               |0            |0             |
|1201505319257608197|2019-12-02 14:16:05|aldanah_94  |reply     |1201501166716227584|0            |0             |
+-------------------+-------------------+------------+----------+-------------------+-------------+--------------+
```

For example, to count tweets of each type per hour:

```scala
import org.apache.spark.sql.functions.date_trunc

df.tweets
  .groupBy(date_trunc("hour", $"created_at").as("hour"), $"tweet_type")
  .count()
  .orderBy("hour")
```

```python
from pyspark.sql.functions import date_trunc

df.tweets().groupBy(date_trunc("hour", "created_at").alias("hour"), "tweet_type").count().orderBy("hour")
```

## Extract tweet data

Every extraction method returns the tweet's ID as its first column, so you
can join results back to `tweets` or to each other.

### Tweet IDs

One row per tweet. Tweet IDs are the usual way to share a Twitter dataset,
since Twitter's terms restrict sharing full tweets.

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

The [BCP 47](https://tools.ietf.org/html/bcp47) identifier of the language
Twitter detected.

```scala
df.language.show(3, false)
```

```python
df.language().show(3, False)
```

```
+-------------------+----+
|id_str             |lang|
+-------------------+----+
|1201505319257403392|tl  |
|1201505319282565121|ja  |
|1201505319257608197|ar  |
+-------------------+----+
```

### User information

Details of the account that posted each tweet, as they were when the tweet
was collected. The user's own ID is `user_id_str` (v1.1) or `author_id` (v2).

```scala
df.userInfo.show(2, false)
```

```python
df.userInfo().show(2, False)
```

```
+-------------------+----------------+---------------+-------------+-------------------+--------+-------------------+------------+--------------+--------+
|id_str             |favourites_count|followers_count|friends_count|user_id_str        |location|name               |screen_name |statuses_count|verified|
+-------------------+----------------+---------------+-------------+-------------------+--------+-------------------+------------+--------------+--------+
|1201505319257403392|8302            |101            |133          |1027887558032732161|nct🌱   |车美               |M_chemei    |3720          |false   |
|1201505319282565121|2552            |73             |218          |2548066344         |NULL    |ひーこ☆禿げても愛せ|heeko_gr_029|15830         |false   |
+-------------------+----------------+---------------+-------------+-------------------+--------+-------------------+------------+--------------+--------+
```

If the data has neither a v1.1 `user` nor a v2 `author` field, `userInfo`
raises an error.

### Text

The full text of each tweet, as described in [the tweets table](#the-tweets-table).

```scala
df.text.show(3, false)
```

```python
df.text().show(3, False)
```

```
+-------------------+---------------------------------+
|id_str             |text                             |
+-------------------+---------------------------------+
|1201505319257403392|Baket ang pogi mo???             |
|1201505319282565121|今日すげぇな！#安元江口と夜あそび|
|1201505319257608197|@flower_1901 عسى الله يوفقنا 🙏🏻|
+-------------------+---------------------------------+
```

If the data has no text fields, `text` raises an error.

### Times

When each tweet was posted, as a timestamp.

```scala
df.times.show(3, false)
```

```python
df.times().show(3, False)
```

```
+-------------------+-------------------+
|id_str             |created_at         |
+-------------------+-------------------+
|1201505319257403392|2019-12-02 14:16:05|
|1201505319282565121|2019-12-02 14:16:05|
|1201505319257608197|2019-12-02 14:16:05|
+-------------------+-------------------+
```

### Sources

The client used to post each tweet, as an HTML link.

```scala
df.sources.show(3, false)
```

```python
df.sources().show(3, False)
```

```
+-------------------+------------------------------------------------------------------------------------+
|id_str             |source                                                                              |
+-------------------+------------------------------------------------------------------------------------+
|1201505319257403392|<a href="http://twitter.com/download/android" rel="nofollow">Twitter for Android</a>|
|1201505319282565121|<a href="http://twitter.com/download/android" rel="nofollow">Twitter for Android</a>|
|1201505319257608197|<a href="http://twitter.com/download/iphone" rel="nofollow">Twitter for iPhone</a>  |
+-------------------+------------------------------------------------------------------------------------+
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
+-------------------+------------------------+
|id_str             |hashtags                |
+-------------------+------------------------+
|1201505319282565121|安元江口と夜あそび      |
|1201505319278563335|DavidoDidntCum          |
|1201505319261818881|DEMoniocratas           |
|1201505319265783809|もっとホットなクリスマス|
|1201505323456114688|Tenerife                |
+-------------------+------------------------+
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
+-------------------+-----------------------------------------------------------+------------+
|id_str             |url                                                        |url_type    |
+-------------------+-----------------------------------------------------------+------------+
|1201505319286984705|https://t.co/hONLvNozJg                                    |url         |
|1201505319286984705|https://twitter.com/komsakaddams/status/1198868305668296705|expanded_url|
+-------------------+-----------------------------------------------------------+------------+
```

Usually you want only one form. For example, to get just the expanded links:

```scala
df.urls.where($"url_type" === "expanded_url")
```

```python
df.urls().where("url_type = 'expanded_url'")
```

To count linked websites, use [`topDomains`](#top-domains).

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
+-------------------+-----------------------------------------------+
|id_str             |image_url                                      |
+-------------------+-----------------------------------------------+
|1201505319274332165|https://pbs.twimg.com/media/EKjNNRFXsAANHyQ.jpg|
|1201505319270146049|https://pbs.twimg.com/media/EKvWq8LXsAE_HhV.jpg|
|1201505319278534657|https://pbs.twimg.com/media/EKx9va5XUAEKcry.jpg|
+-------------------+-----------------------------------------------+
```

### Video URLs

One row per _variant_ of each attached video. Twitter stores each video in
several formats and sizes (an `.m3u8` streaming playlist plus one or more
`.mp4` files), so a single video usually gives several rows, all with the
same tweet ID.

```scala
big.videoUrls.show(4, false)
```

```python
big.videoUrls().show(4, False)
```

```
+-------------------+---------------------------------------------------------------------------------------------------+
|id_str             |video_url                                                                                          |
+-------------------+---------------------------------------------------------------------------------------------------+
|1201505319286759424|https://video.twimg.com/ext_tw_video/1201113203125583872/pu/pl/mLQJE9rIBSE6DaQ_.m3u8?tag=10        |
|1201505319286759424|https://video.twimg.com/ext_tw_video/1201113203125583872/pu/vid/460x258/o5wbkNtC_yVBiGvM.mp4?tag=10|
|1201505319274176512|https://video.twimg.com/ext_tw_video/1200729524045901825/pu/pl/1LRDIgIbWofMDpOa.m3u8?tag=10        |
|1201505319274176512|https://video.twimg.com/ext_tw_video/1200729524045901825/pu/vid/360x638/KrMl6qgy_8ugHBW-.mp4?tag=10|
+-------------------+---------------------------------------------------------------------------------------------------+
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
+-------------------+-----------------------------------------------------------+
|id_str             |animated_gif_url                                           |
+-------------------+-----------------------------------------------------------+
|1201505323489431558|https://pbs.twimg.com/tweet_video_thumb/EKyat33U4AEpVFf.jpg|
|1201505331848679427|https://pbs.twimg.com/tweet_video_thumb/EKyQ1fAU8AM7r1I.jpg|
|1201505340237344768|https://pbs.twimg.com/tweet_video_thumb/EKyau1OU8AAD_OZ.jpg|
+-------------------+-----------------------------------------------------------+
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
+-------------------+-----------------------------------------------+
|id_str             |media_url                                      |
+-------------------+-----------------------------------------------+
|1201505319274332165|https://pbs.twimg.com/media/EKjNNRFXsAANHyQ.jpg|
|1201505319270146049|https://pbs.twimg.com/media/EKvWq8LXsAE_HhV.jpg|
|1201505319278534657|https://pbs.twimg.com/media/EKx9va5XUAEKcry.jpg|
+-------------------+-----------------------------------------------+
```

## Interactions and networks

### Interactions

One row per interaction between two users: a mention, retweet, quote, or
reply. Each row has the tweet, the user who posted it, the
`interaction_type`, and the user on the other end (`target_...`).

- A tweet can produce several rows, for example a reply that also mentions
  two other users.
- Retweets produce only a `retweet` row. The users mentioned in the
  retweeted text were mentioned by the original author, not the retweeter.

```scala
big.interactions.show(4, false)
```

```python
big.interactions().show(4, False)
```

```
+-------------------+------------------+--------------+----------------+-------------------+------------------+
|id_str             |user_id_str       |screen_name   |interaction_type|target_user_id_str |target_screen_name|
+-------------------+------------------+--------------+----------------+-------------------+------------------+
|1201505319257608197|715850628         |aldanah_94    |mention         |1137488112932839425|flower_1901       |
|1201505319261745152|703120446         |vinismachadoo |mention         |128913737          |nataliacretina    |
|1201505319286755328|973424490934714368|isao777sp2    |mention         |185932596          |youbo777          |
|1201505319270010886|1221632856        |dian05ramadita|mention         |971246922513215488 |bangmand97        |
+-------------------+------------------+--------------+----------------+-------------------+------------------+
```

### Interaction graph

`interactionGraph` combines interactions into a weighted, directed network:
one row per pair of users and interaction type, with `weight` counting how
many times it happened, heaviest first. Nodes are usernames, or user IDs
where the username is unknown.

```scala
big.interactionGraph.show(4, false)
```

```python
big.interactionGraph().show(4, False)
```

```
+--------------+---------------+----------------+------+
|source        |target         |interaction_type|weight|
+--------------+---------------+----------------+------+
|H_KANNA___0203|Hamama_MTC     |retweet         |2     |
|MeMeaw_K      |GOT7Official   |mention         |2     |
|druxofstyles  |Harry_Styles   |mention         |2     |
|thegaryspivack|realDonaldTrump|mention         |2     |
+--------------+---------------+----------------+------+
```

To study one kind of interaction, filter first, for example
`where($"interaction_type" === "retweet")` for a retweet network.

### Export to Gephi

Write the graph as [GraphML](http://graphml.graphdrawing.org/), which
[Gephi](https://gephi.org/) and most network analysis tools open directly:

```scala
GraphML.write(big.interactionGraph, "/path/to/interactions.graphml")
```

```python
write_graphml(big.interactionGraph(), "/path/to/interactions.graphml")
```

The file is written on the machine running the Spark driver, and any
existing file is replaced. The whole graph is gathered on the driver to
write it, which is fine for the aggregated graph but may not be for a very
large one; in that case, filter it first (for example
`where($"weight" >= 2)`).

Alternatively, write the graph as CSV and use Gephi's spreadsheet import.
Gephi expects edge columns named `Source`, `Target`, and `Weight`, so rename
them first with `withColumnRenamed`.

## Filter tweets

Filters return the original DataFrame, with all its columns, minus the tweets
they remove. Combine them with each other or with any other method:

```scala
big.dedupe.removeRetweets.removeSensitive.hashtags
```

```python
big.dedupe().removeRetweets().removeSensitive().hashtags()
```

### Remove duplicates

Removes repeated copies of the same tweet (by tweet ID), keeping one.
Datasets built from several overlapping searches or collection runs often
contain duplicates, which inflate every count, so it's worth running first.

```scala
big.union(big).count()        // 1000
big.union(big).dedupe.count() // 500
```

```python
big.union(big).count()          # 1000
big.union(big).dedupe().count()  # 500
```

### Remove retweets

Removes retweets. Quote tweets and replies are kept.

```scala
big.removeRetweets.count() // 230
```

```python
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

## Rankings

Each ranking is sorted from highest to lowest. Use `show(n)` or `limit(n)`
for the top `n`.

Counts named `max_..._count` are Twitter's totals at the time the tweets
were collected, so they include activity outside your dataset. When a tweet
appears more than once, the highest count seen is used. The other counts
are counted within your data.

### Most retweeted tweets

Tweets that appear as retweets in your data, by Twitter's retweet count.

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

### Most liked tweets

Tweets in your data (other than retweets), plus the tweets they retweet or
quote (and, for v2, reply to), by Twitter's like count.

```scala
big.mostLiked.show(5, false)
```

```python
big.mostLiked().show(5, False)
```

```
+-------------------+--------------+
|tweet_id           |max_like_count|
+-------------------+--------------+
|1200990415089876992|367146        |
|1200868726045913090|217459        |
|1194600053614112768|180082        |
|1201234022145437696|172495        |
|988493997260902401 |130823        |
+-------------------+--------------+
```

### Most quoted tweets

Tweets quoted in your data, by how many quote tweets in your data quote
them.

```scala
big.mostQuoted.show(3, false)
```

```python
big.mostQuoted().show(3, False)
```

```
+-------------------+------------+
|tweet_id           |times_quoted|
+-------------------+------------+
|1201504825223131139|2           |
|1132344137791836161|1           |
|1161232277088563200|1           |
+-------------------+------------+
```

### Most active users

Users by how many tweets they posted in your data, including retweets.
Apply `removeRetweets` first to count only their own tweets.

```scala
big.mostActiveUsers.show(3, false)
```

```python
big.mostActiveUsers().show(3, False)
```

```
+-------------------+--------------+-----------+
|id_str             |screen_name   |tweet_count|
+-------------------+--------------+-----------+
|1119945361882116096|H_KANNA___0203|2          |
|1169933431456849926|m7mod44417149 |2          |
|1003184921760890880|anissaaaa_213 |1          |
+-------------------+--------------+-----------+
```

### Most mentioned users

Users by how many times they're mentioned in your data. As with
[interactions](#interactions), mentions inside retweets aren't counted.

```scala
big.mostMentioned.show(3, false)
```

```python
big.mostMentioned().show(3, False)
```

```
+---------+---------------+-------------+
|id_str   |screen_name    |mention_count|
+---------+---------------+-------------+
|181561712|Harry_Styles   |6            |
|25073877 |realDonaldTrump|3            |
|573299587|GOT7Official   |2            |
+---------+---------------+-------------+
```

### Top domains

Websites linked to in your data, by how many times they're linked. twut uses
each link's `unshortened_url` if your data has one, otherwise its
`expanded_url`, and drops a leading `www.`. Every tweet that shares a link
counts, including retweets.

```scala
big.topDomains.show(3, false)
```

```python
big.topDomains().show(3, False)
```

```
+--------------+-----+
|domain        |count|
+--------------+-----+
|twitter.com   |40   |
|hstyles.lnk.to|4    |
|facebook.com  |2    |
+--------------+-----+
```

`twitter.com` links are usually quoted tweets. Filter them out with
`where($"domain" =!= "twitter.com")` (Scala) or
`where("domain != 'twitter.com'")` (Python) to see outside sites. Link
shorteners such as `bit.ly` count as their own domain unless your data
includes unshortened URLs.

## When fields are missing

Spark builds a DataFrame's columns from the fields that appear in the data,
so a dataset in which no tweet has a hashtag has no hashtag field at all.
twut handles this as follows:

- `hashtags`, `urls`, the media URL methods, `interactions`, and the
  rankings return an empty DataFrame with the usual columns.
- `tweets` fills any column it can't find with nulls.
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

Because every result has the tweet ID, you can join results together. For
example, to get each hashtag with when it was used:

```scala
big.hashtags.join(big.times, "id_str")
```

```python
big.hashtags().join(big.times(), "id_str")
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

- **Every extraction method returns the tweet ID as its first column**
  (`id_str` for v1.1, `id` for v2). Code that reads results by position
  needs updating; code that selects columns by name keeps working.
- `userInfo` names the user's own ID `user_id_str` (v1.1) or `author_id`
  (v2), since `id_str` and `id` are now the tweet's ID.
- `text` returns one `text` column with the full, untruncated text, instead
  of `full_text` and/or `text` as stored.
- `times` returns `created_at` as a timestamp instead of a string.
- `urls` returns a `url_type` column alongside `url`.
- `removeSensitive` now keeps tweets flagged `possibly_sensitive: false`.
  Previously it removed them, so it now keeps many more tweets (480 of 500 in
  the sample, up from 246).
- `userInfo` and `text` raise an error when their fields are missing, instead
  of returning an empty DataFrame.
- For v2 data, `ids`, `removeRetweets`, `removeSensitive`, and
  `removeNonVerified` now work (they failed before), and `videoUrls` and
  `animatedGifUrls` return URLs (they returned nothing useful before).
- **PySpark needs the twut JAR** as well as the ZIP: the Python API now calls
  the Scala implementation. See the [README](../README.md#pyspark-python).
- twut is built against Spark 3.5 and needs Java 11 or 17.

New in this release: `tweets`, `dedupe`, `interactions`,
`interactionGraph` and GraphML export, `mostLiked`, `mostQuoted`,
`mostActiveUsers`, `mostMentioned`, and `topDomains`.
