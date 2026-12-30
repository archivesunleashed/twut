/*
 * Copyright © 2019 The Archives Unleashed Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.archivesunleashed

import com.google.common.io.Resources
import java.nio.file.{Files, Paths}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, desc, transform}
import org.junit.runner.RunWith
import org.scalatest.junit.JUnitRunner
import org.scalatest.{BeforeAndAfterAll, FunSuite}

@RunWith(classOf[JUnitRunner])
class TwutTest extends FunSuite with BeforeAndAfterAll {
  private val tweets = Resources.getResource("10-sample.jsonl").getPath
  private val bigTweets = Resources.getResource("500-sample.jsonl").getPath
  private val v2Tweets = Resources.getResource("10-v2-sample.jsonl").getPath
  private val v2Media = Resources.getResource("v2-media-sample.jsonl").getPath
  private val v2Interactions =
    Resources.getResource("v2-interactions-sample.jsonl").getPath
  private val v1Unshortened =
    Resources.getResource("v1-unshortened-sample.jsonl").getPath
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession
      .builder()
      .master("local[4]")
      .appName("twut-test")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    if (spark != null) {
      spark.stop()
    }
  }

  private def read(path: String): DataFrame = spark.read.json(path)

  /** Values of one column, in row order. */
  private def values(df: DataFrame, column: String): Seq[Any] =
    df.select(column).collect().map(_.get(0)).toSeq

  test("Every extraction method returns the tweet ID first") {
    val v1 = read(bigTweets)
    val v2 = read(v2Tweets)
    val methods: Seq[DataFrame => DataFrame] = Seq(
      _.ids,
      _.language,
      _.userInfo,
      _.text,
      _.times,
      _.sources,
      _.hashtags,
      _.urls,
      _.animatedGifUrls,
      _.imageUrls,
      _.videoUrls,
      _.mediaUrls,
      _.tweets,
      _.interactions
    )
    methods.foreach { method =>
      assert(method(v1).columns.head == "id_str")
      assert(method(v2).columns.head == "id")
    }
  }

  test("ID Extraction") {
    val ids = values(read(tweets).ids.orderBy(desc("id_str")), "id_str")
    assert(
      ids.take(3) == Seq(
        "1201505319286984705",
        "1201505319286755328",
        "1201505319282565121"
      )
    )
  }

  test("ID Extraction v2") {
    val ids = values(read(v2Tweets).ids.orderBy(desc("id")), "id")
    assert(ids.head == "1585991631823683588")
  }

  test("Language Extraction") {
    assert(
      values(read(tweets).language, "lang").take(3) == Seq("tl", "ja", "ar")
    )
  }

  test("User Info Extraction") {
    val row = read(tweets).userInfo.orderBy(desc("user_id_str")).head()
    assert(row.getAs[Long]("favourites_count") == 2331)
    assert(row.getAs[Long]("followers_count") == 91)
    assert(row.getAs[Long]("friends_count") == 83)
    assert(row.getAs[String]("user_id_str") == "973424490934714368")
    assert(row.getAs[String]("location") == "日本 山口")
    assert(row.getAs[String]("name") == "イサオ(^^)最近ディスクにハマル🎵")
    assert(row.getAs[String]("screen_name") == "isao777sp2")
    assert(row.getAs[Long]("statuses_count") == 2137)
    assert(!row.getAs[Boolean]("verified"))
  }

  test("User Info Extraction v2") {
    val columns = read(v2Tweets).userInfo.columns
    assert(columns.head == "id")
    assert(Seq("author_id", "username", "verified").forall(columns.contains))
  }

  test("Text Extraction") {
    val textDF = read(tweets).text
    assert(textDF.columns.toSeq == Seq("id_str", "text"))
    assert(
      values(textDF, "text").take(3) == Seq(
        "Baket ang pogi mo???",
        "今日すげぇな！#安元江口と夜あそび",
        "@flower_1901 عسى الله يوفقنا 🙏🏻"
      )
    )
  }

  test("Text Extraction returns full text") {
    val text = read(bigTweets).text
    def textOf(id: String): String =
      text.where(s"id_str = '$id'").head().getAs[String]("text")

    // Truncated tweet: full text comes from extended_tweet.
    val extended = textOf("1201505319278407681")
    assert(extended.length == 161)
    assert(extended.endsWith("siswa SD dan MIN https://t.co/KYLURBghee"))

    // Retweet: "RT @user: " plus the retweeted tweet's full text.
    val retweet = textOf("1201505319295143936")
    assert(retweet.startsWith("RT @"))
    assert(retweet.length == 232)
    assert(!retweet.endsWith("…"))
  }

  test("Text Extraction v2 returns full retweet text") {
    val text = read(v2Tweets).text
      .where("id = '1585991631341510657'")
      .head()
      .getAs[String]("text")
    assert(text.startsWith("RT @Astronomiaum: "))
    assert(text.endsWith("o das operações. https://t.co/gnM0Ez09jH"))
  }

  test("Times Extraction returns timestamps") {
    val v1 = read(tweets).times
    assert(v1.schema("created_at").dataType.typeName == "timestamp")
    assert(
      v1.head().getTimestamp(1).toInstant.toString == "2019-12-02T14:16:05Z"
    )

    val v2 = read(v2Tweets).times
    assert(
      v2.head().getTimestamp(1).toInstant.toString == "2022-10-28T13:47:25Z"
    )
  }

  test("Source Extraction") {
    val sources = values(read(tweets).sources, "source")
    assert(
      sources.head == "<a href=\"http://twitter.com/download/android\" rel=\"nofollow\">Twitter for Android</a>"
    )
    assert(
      sources(
        2
      ) == "<a href=\"http://twitter.com/download/iphone\" rel=\"nofollow\">Twitter for iPhone</a>"
    )
  }

  test("Hashtag Extraction") {
    val row = read(tweets).hashtags.head()
    assert(row.getAs[String]("id_str") == "1201505319282565121")
    assert(row.getAs[String]("hashtags") == "安元江口と夜あそび")
  }

  test("Url Extraction") {
    val urls = read(tweets).urls.collect()
    assert(urls.length == 2)
    assert(urls(0).getAs[String]("url") == "https://t.co/hONLvNozJg")
    assert(urls(0).getAs[String]("url_type") == "url")
    assert(
      urls(1).getAs[String](
        "url"
      ) == "https://twitter.com/komsakaddams/status/1198868305668296705"
    )
    assert(urls(1).getAs[String]("url_type") == "expanded_url")
  }

  test("Animated Gif Url Extraction") {
    assert(
      values(read(bigTweets).animatedGifUrls, "animated_gif_url")
        .take(3) == Seq(
        "https://pbs.twimg.com/tweet_video_thumb/EKyat33U4AEpVFf.jpg",
        "https://pbs.twimg.com/tweet_video_thumb/EKyQ1fAU8AM7r1I.jpg",
        "https://pbs.twimg.com/tweet_video_thumb/EKyau1OU8AAD_OZ.jpg"
      )
    )
  }

  test("Image Url Extraction") {
    assert(
      values(read(bigTweets).imageUrls, "image_url").take(3) == Seq(
        "https://pbs.twimg.com/media/EKjNNRFXsAANHyQ.jpg",
        "https://pbs.twimg.com/media/EKvWq8LXsAE_HhV.jpg",
        "https://pbs.twimg.com/media/EKx9va5XUAEKcry.jpg"
      )
    )
  }

  test("Video Url Extraction") {
    assert(
      values(read(bigTweets).videoUrls, "video_url").take(3) == Seq(
        "https://video.twimg.com/ext_tw_video/1201113203125583872/pu/pl/mLQJE9rIBSE6DaQ_.m3u8?tag=10",
        "https://video.twimg.com/ext_tw_video/1201113203125583872/pu/vid/460x258/o5wbkNtC_yVBiGvM.mp4?tag=10",
        "https://video.twimg.com/ext_tw_video/1200729524045901825/pu/pl/1LRDIgIbWofMDpOa.m3u8?tag=10"
      )
    )
  }

  test("Media Url Extraction") {
    assert(
      values(read(bigTweets).mediaUrls, "media_url").take(3) == Seq(
        "https://pbs.twimg.com/media/EKjNNRFXsAANHyQ.jpg",
        "https://pbs.twimg.com/media/EKvWq8LXsAE_HhV.jpg",
        "https://pbs.twimg.com/media/EKx9va5XUAEKcry.jpg"
      )
    )
  }

  test("Media Url Extraction v2") {
    assert(
      values(read(v2Tweets).mediaUrls, "media_url") == Seq(
        "https://pbs.twimg.com/media/FgJqofEXEAAdQgA.jpg"
      )
    )
  }

  test("Video, GIF, and image Url Extraction v2") {
    val tweetsDF = read(v2Media)

    assert(
      values(tweetsDF.videoUrls, "video_url") == Seq(
        "https://example.com/media/video2_480.mp4",
        "https://example.com/media/video2.m3u8"
      )
    )
    assert(values(tweetsDF.videoUrls, "id") == Seq("2", "2"))
    assert(
      values(tweetsDF.animatedGifUrls, "animated_gif_url") == Seq(
        "https://example.com/media/gif3_thumb.jpg"
      )
    )
    assert(
      values(tweetsDF.imageUrls, "image_url") == Seq(
        "https://example.com/media/photo1.jpg"
      )
    )
    assert(tweetsDF.mediaUrls.count == 4)
  }

  test("Tweets table") {
    val tweetsDF = read(bigTweets).tweets
    assert(
      tweetsDF.columns.toSeq == Seq(
        "id_str",
        "created_at",
        "user_id_str",
        "screen_name",
        "text",
        "lang",
        "source",
        "tweet_type",
        "referenced_tweet_id",
        "retweet_count",
        "favorite_count",
        "reply_count",
        "quote_count"
      )
    )
    assert(tweetsDF.count == 500)

    val types = tweetsDF
      .groupBy("tweet_type")
      .count()
      .collect()
      .map(r => r.getString(0) -> r.getLong(1))
      .toMap
    assert(
      types == Map(
        "original" -> 105,
        "retweet" -> 270,
        "quote" -> 22,
        "reply" -> 103
      )
    )

    val reply = tweetsDF.where("id_str = '1201505319257608197'").head()
    assert(reply.getAs[String]("tweet_type") == "reply")
    assert(reply.getAs[String]("referenced_tweet_id") == "1201501166716227584")
  }

  test("Tweets table v2") {
    val tweetsDF = read(v2Tweets).tweets
    assert(
      tweetsDF.columns.toSeq == Seq(
        "id",
        "created_at",
        "author_id",
        "username",
        "text",
        "lang",
        "source",
        "tweet_type",
        "referenced_tweet_id",
        "retweet_count",
        "like_count",
        "reply_count",
        "quote_count"
      )
    )
    val retweet = tweetsDF.where("id = '1585991631341510657'").head()
    assert(retweet.getAs[String]("tweet_type") == "retweet")
    assert(
      retweet.getAs[String]("referenced_tweet_id") == "1585795370201645056"
    )
    assert(retweet.getAs[String]("username") == "andrey_skater")
    assert(tweetsDF.where("tweet_type = 'retweet'").count == 8)
  }

  test("Dedupe") {
    val tweetsDF = read(bigTweets)
    assert(tweetsDF.union(tweetsDF).count == 1000)
    assert(tweetsDF.union(tweetsDF).dedupe.count == 500)

    val v2 = read(v2Tweets)
    assert(v2.union(v2).dedupe.count == 10)
  }

  test("Interactions") {
    val interactions = read(bigTweets).interactions
    assert(
      interactions.columns.toSeq == Seq(
        "id_str",
        "user_id_str",
        "screen_name",
        "interaction_type",
        "target_user_id_str",
        "target_screen_name"
      )
    )
    val types = interactions
      .groupBy("interaction_type")
      .count()
      .collect()
      .map(r => r.getString(0) -> r.getLong(1))
      .toMap
    assert(
      types == Map(
        "mention" -> 145,
        "retweet" -> 270,
        "quote" -> 22,
        "reply" -> 108
      )
    )
  }

  test("Interactions v2") {
    val interactions = read(v2Tweets).interactions
    assert(interactions.where("interaction_type = 'retweet'").count == 8)
    // Mentions in retweets are not counted.
    val mentions = interactions.where("interaction_type = 'mention'").collect()
    assert(mentions.length == 1)
    assert(mentions.head.getAs[String]("target_username") == "YouTube")
  }

  test("Interaction graph and GraphML") {
    val graph = read(bigTweets).interactionGraph
    assert(
      graph.columns.toSeq == Seq(
        "source",
        "target",
        "interaction_type",
        "weight"
      )
    )
    val top = graph.head()
    assert(top.getAs[Long]("weight") == 2)

    val path = Files.createTempFile("twut", ".graphml")
    GraphML.write(graph, path.toString)
    val xml = new String(Files.readAllBytes(path), "UTF-8")
    Files.delete(path)
    assert(xml.startsWith("<?xml"))
    assert(xml.contains("<data key=\"label\">Harry_Styles</data>"))
    assert(xml.split("<edge ").length - 1 == graph.count)
  }

  test("Remove Sensitive Tweets") {
    val tweetsDF = read(bigTweets)
    assert(tweetsDF.count == 500)
    assert(tweetsDF.removeSensitive.count == 480)
    assert(read(v2Tweets).removeSensitive.count == 10)
  }

  test("Remove Retweets") {
    assert(read(bigTweets).removeRetweets.count == 230)
    val v2 = read(v2Tweets)
    assert(v2.removeRetweets.count == 2)
    // v2 detection must not depend on media being present.
    assert(v2.drop("attachments").removeRetweets.count == 2)
  }

  test("Remove non-verified user tweets") {
    assert(read(bigTweets).removeNonVerified.count == 5)
    assert(read(v2Tweets).removeNonVerified.count == 0)
  }

  test("Most Retweeted") {
    val top = read(bigTweets).mostRetweeted.head()
    assert(top.getAs[String]("tweet_id") == "1201234022145437696")
    assert(top.getAs[Long]("max_retweet_count") == 64427)
  }

  test("Most Liked") {
    val top = read(bigTweets).mostLiked.head()
    assert(top.getAs[String]("tweet_id") == "1200990415089876992")
    assert(top.getAs[Long]("max_like_count") == 367146)

    val topV2 = read(v2Tweets).mostLiked.head()
    assert(topV2.getAs[String]("tweet_id") == "1585854401532526594")
    assert(topV2.getAs[Long]("max_like_count") == 40870)
  }

  test("Most Quoted") {
    val top = read(bigTweets).mostQuoted.head()
    assert(top.getAs[String]("tweet_id") == "1201504825223131139")
    assert(top.getAs[Long]("times_quoted") == 2)
    assert(read(v2Tweets).mostQuoted.count == 0)
  }

  test("Most Active Users") {
    val users = read(bigTweets).mostActiveUsers
    assert(users.columns.toSeq == Seq("id_str", "screen_name", "tweet_count"))
    assert(users.head().getAs[Long]("tweet_count") == 2)
    assert(users.agg(Map("tweet_count" -> "sum")).head().getLong(0) == 500)

    val usersV2 = read(v2Tweets).mostActiveUsers
    assert(usersV2.columns.toSeq == Seq("id", "username", "tweet_count"))
  }

  test("Most Mentioned") {
    val top = read(bigTweets).mostMentioned.head()
    assert(top.getAs[String]("id_str") == "181561712")
    assert(top.getAs[String]("screen_name") == "Harry_Styles")
    assert(top.getAs[Long]("mention_count") == 6)
  }

  test("Top Domains") {
    val top = read(bigTweets).topDomains.head()
    assert(top.getAs[String]("domain") == "twitter.com")
    assert(top.getAs[Long]("count") == 40)

    assert(read(v2Tweets).topDomains.head().getAs[String]("domain") == "bbc.in")
  }

  test("Missing fields return empty results") {
    // Neither sample has hashtags; the v2 sample has no extended_entities.
    val v1DF = read(tweets).drop("entities", "extended_entities")
    val v2DF = read(v2Media)

    assert(v1DF.hashtags.columns.toSeq == Seq("id_str", "hashtags"))
    assert(v1DF.hashtags.count == 0)
    assert(v1DF.urls.columns.toSeq == Seq("id_str", "url", "url_type"))
    assert(v1DF.urls.count == 0)
    assert(v1DF.mediaUrls.count == 0)
    assert(v1DF.topDomains.count == 0)
    assert(v2DF.hashtags.count == 0)
    assert(v2DF.drop("attachments").mediaUrls.count == 0)
    assert(v2DF.interactions.count == 0)
    assert(v2DF.tweets.count == 4)
  }

  test("Missing text and user fields throw") {
    val tweetsDF = read(tweets)

    intercept[IllegalArgumentException] {
      tweetsDF.drop("text", "full_text").text
    }
    intercept[IllegalArgumentException] {
      tweetsDF.drop("user").userInfo
    }
  }

  // v2 quotes, replies, and long posts (synthetic fixture).

  test("Tweets table v2 with quotes, replies, and long posts") {
    val rows = read(v2Interactions).tweets
      .collect()
      .map(r => r.getAs[String]("id") -> r)
      .toMap
    val longText = rows("1").getAs[String]("text")

    // Long posts use note_tweet, not the truncated text.
    assert(!longText.endsWith("…"))
    assert(longText.length == 360)
    assert(rows("1").getAs[String]("tweet_type") == "original")
    assert(rows("2").getAs[String]("tweet_type") == "quote")
    assert(rows("2").getAs[String]("referenced_tweet_id") == "1")
    assert(rows("3").getAs[String]("tweet_type") == "reply")
    assert(rows("3").getAs[String]("referenced_tweet_id") == "2")
    assert(rows("4").getAs[String]("referenced_tweet_id") == "98")
    // Retweets of long posts get the retweeted post's note_tweet text.
    assert(rows("5").getAs[String]("text") == s"RT @alice: $longText")
  }

  test("Interactions v2 with quotes and replies") {
    val edges = read(v2Interactions).interactions
      .collect()
      .map(r =>
        (
          r.getAs[String]("id"),
          r.getAs[String]("interaction_type"),
          r.getAs[String]("target_author_id"),
          r.getAs[String]("target_username")
        )
      )
      .toSet
    assert(
      edges == Set(
        ("1", "mention", "200", "bob"),
        ("2", "quote", "100", "alice"),
        ("3", "reply", "200", "bob"),
        ("3", "mention", "200", "bob"),
        // Reply to a tweet that wasn't collected: target from in_reply_to_user_id.
        ("4", "reply", "999", null),
        // The retweet's mention of alice is not counted.
        ("5", "retweet", "100", "alice")
      )
    )

    // Nodes without a username fall back to the user ID.
    val graph = read(v2Interactions).interactionGraph
    assert(graph.where("source = 'carol' AND target = '999'").count == 1)
  }

  test("Interactions v2 without embedded authors") {
    val noAuthors = read(v2Interactions).withColumn(
      "referenced_tweets",
      transform(col("referenced_tweets"), _.dropFields("author"))
    )
    val edges = noAuthors.interactions.where("interaction_type != 'mention'")
    // Only the replies remain, via in_reply_to_user_id.
    assert(
      values(edges.orderBy("id"), "target_author_id") == Seq("200", "999")
    )
  }

  test("Rankings v2") {
    val df = read(v2Interactions)

    val retweeted = df.mostRetweeted.head()
    assert(retweeted.getAs[String]("tweet_id") == "1")
    assert(retweeted.getAs[Long]("max_retweet_count") == 6)

    // Highest like count seen, including from the embedded retweeted copy.
    val liked = df.mostLiked.head()
    assert(liked.getAs[String]("tweet_id") == "1")
    assert(liked.getAs[Long]("max_like_count") == 50)

    val quoted = df.mostQuoted.collect()
    assert(quoted.map(_.getAs[String]("tweet_id")).toSeq == Seq("1"))
    assert(quoted.head.getAs[Long]("times_quoted") == 1)

    val mentioned = df.mostMentioned.collect()
    assert(mentioned.map(_.getAs[String]("username")).toSeq == Seq("bob"))
    assert(mentioned.head.getAs[Long]("mention_count") == 2)

    val active = df.mostActiveUsers.head()
    assert(active.getAs[String]("username") == "carol")
    assert(active.getAs[Long]("tweet_count") == 3)

    assert(df.topDomains.head().getAs[String]("domain") == "example.com")
  }

  test("v2 detection without author_id") {
    val df = read(v2Interactions).drop("author_id")
    assert(df.ids.columns.toSeq == Seq("id"))
    assert(df.removeRetweets.count == 4)

    // Media alone is enough to detect v2 data.
    val mediaOnly = read(v2Media).drop("author_id", "edit_history_tweet_ids")
    assert(mediaOnly.ids.columns.toSeq == Seq("id"))
    val mediaKeysOnly = mediaOnly.withColumn(
      "attachments",
      col("attachments").dropFields("media")
    )
    assert(mediaKeysOnly.ids.columns.toSeq == Seq("id"))
  }

  test("v2 data without referenced tweets") {
    val df = read(v2Media)
    assert(df.mostRetweeted.count == 0)
    assert(df.mostLiked.count == 0)
    assert(df.mostQuoted.count == 0)
    assert(df.removeRetweets.count == 4)
    assert(df.tweets.where("tweet_type = 'original'").count == 4)
  }

  // v1.1 with unshortened URLs and no retweets, quotes, replies, or
  // mentions (synthetic fixture).

  test("Url Extraction with unshortened URLs") {
    val urls = read(v1Unshortened).urls
    val unshortened = urls.where("url_type = 'unshortened_url'")
    // The null unshortened_url is dropped.
    assert(values(unshortened, "url") == Seq("https://www.example.org/article"))
    assert(urls.count == 5)
  }

  test("Top Domains prefers unshortened URLs") {
    val domains = read(v1Unshortened).topDomains
      .collect()
      .map(r => r.getAs[String]("domain") -> r.getAs[Long]("count"))
      .toMap
    // bit.ly is replaced by its unshortened URL; the other falls back to
    // expanded_url.
    assert(domains == Map("example.org" -> 1, "example.net" -> 1))
  }

  test("v1 data without retweets, quotes, replies, or mentions") {
    val df = read(v1Unshortened)

    val interactions = df.interactions
    assert(interactions.count == 0)
    assert(
      interactions.columns.toSeq == Seq(
        "id_str",
        "user_id_str",
        "screen_name",
        "interaction_type",
        "target_user_id_str",
        "target_screen_name"
      )
    )
    assert(df.interactionGraph.count == 0)
    assert(df.mostMentioned.count == 0)
    assert(df.mostRetweeted.count == 0)
    assert(df.mostQuoted.count == 0)
    assert(df.removeRetweets.count == 2)
    assert(df.removeSensitive.count == 2)
    assert(values(df.tweets, "tweet_type") == Seq("original", "original"))

    assert(values(df.mostLiked, "tweet_id") == Seq("11", "12"))
    assert(df.drop("favorite_count").mostLiked.count == 0)
  }

  test("Most Liked v1 without like counts on the tweets themselves") {
    // Retweeted and quoted tweets still carry their own counts.
    val liked = read(bigTweets).drop("favorite_count").mostLiked.head()
    assert(liked.getAs[String]("tweet_id") == "1200990415089876992")
  }

}
