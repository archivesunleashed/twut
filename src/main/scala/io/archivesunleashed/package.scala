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

package io

import scala.util.Try
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions.{
  array_contains,
  asc,
  coalesce,
  col,
  concat,
  count,
  desc,
  element_at,
  explode,
  expr,
  filter,
  first,
  lit,
  lower,
  max,
  not,
  regexp_replace,
  substring,
  to_timestamp,
  when
}
import org.apache.spark.sql.types.{
  DataType,
  LongType,
  StringType,
  TimestampType
}

/**
  * Package object which supplies implicits to augment generic DataFrames with twut-specific transformations.
  */
package object archivesunleashed {

  /** Implicit class to add Twitter-specific transformations to DataFrames.
    *
    * Every method works on both Twitter API v1.1 data and flattened v2 data,
    * and keeps each API's own column names: a tweet's ID is "id_str" in v1.1
    * and "id" in v2.
    */
  implicit class Twut(df: DataFrame) {

    /** Checks to see if a column exists.
      *
      * @return boolean.
      */
    private def hasColumn(column: String): Boolean =
      Try(df.col(column)).isSuccess

    /** Checks if the DataFrame contains flattened Twitter v2 data.
      *
      * Every flattened v2 tweet has "author_id" and "edit_history_tweet_ids",
      * so detection does not depend on the presence of media.
      *
      * @return boolean.
      */
    private def isV2Data: Boolean =
      hasColumn("author_id") ||
        hasColumn("edit_history_tweet_ids") ||
        hasColumn("attachments.media") ||
        hasColumn("attachments.media_keys")

    /** The column, or null if the data doesn't have it. */
    private def optional(column: String): Column =
      if (hasColumn(column)) col(column) else lit(null)

    /** Name of the tweet ID column: "id_str" (v1.1) or "id" (v2). */
    private def idColumn: String = if (isV2Data) "id" else "id_str"

    private def tweetId: Column = col(idColumn)

    /** Returns an empty DataFrame with the given columns, used when the field
      * a method extracts is absent from the data.
      */
    private def emptyColumns(columns: (String, DataType)*): DataFrame =
      df.select(columns.map { case (name, dataType) =>
        lit(null).cast(dataType).as(name)
      }: _*)
        .where(lit(false))

    private def emptyStrings(names: String*): DataFrame =
      emptyColumns(names.map(_ -> StringType): _*)

    // v1.1 helpers.

    private def v1IsRetweet: Column =
      if (hasColumn("retweeted_status")) col("retweeted_status").isNotNull
      else lit(false)

    /** Full text of a v1.1 tweet; prefix is "" or e.g. "retweeted_status.". */
    private def v1FullText(prefix: String): Column =
      coalesce(
        optional(s"${prefix}extended_tweet.full_text"),
        optional(s"${prefix}full_text"),
        optional(s"${prefix}text")
      )

    // v2 helpers.

    /** Whether a v2 tweet references a tweet of the given type ("retweeted",
      * "quoted", or "replied_to").
      */
    private def v2HasRef(refType: String): Column =
      if (hasColumn("referenced_tweets.type")) {
        coalesce(
          array_contains(col("referenced_tweets.type"), refType),
          lit(false)
        )
      } else {
        lit(false)
      }

    /** A field of the referenced tweet of the given type, or null. */
    private def v2RefField(refType: String, field: String): Column = {
      if (hasColumn(s"referenced_tweets.$field")) {
        val ref = element_at(
          filter(col("referenced_tweets"), r => r.getField("type") === refType),
          1
        )
        field.split('.').foldLeft(ref)(_.getField(_))
      } else {
        lit(null)
      }
    }

    // Columns shared by several methods.

    /** Full, untruncated tweet text. Retweets get "RT @user: " followed by
      * the full text of the retweeted tweet.
      */
    private def fullText: Column = {
      if (isV2Data) {
        val own = coalesce(optional("note_tweet.text"), optional("text"))
        val retweeted = concat(
          lit("RT @"),
          v2RefField("retweeted", "author.username"),
          lit(": "),
          coalesce(
            v2RefField("retweeted", "note_tweet.text"),
            v2RefField("retweeted", "text")
          )
        )
        coalesce(retweeted, own).cast(StringType)
      } else {
        val own = v1FullText("")
        val retweeted = concat(
          lit("RT @"),
          optional("retweeted_status.user.screen_name"),
          lit(": "),
          v1FullText("retweeted_status.")
        )
        when(v1IsRetweet, coalesce(retweeted, own))
          .otherwise(own)
          .cast(StringType)
      }
    }

    /** Tweet creation time as a timestamp. */
    private def createdAt: Column = {
      if (!hasColumn("created_at")) {
        lit(null).cast(TimestampType)
      } else if (isV2Data) {
        to_timestamp(col("created_at"))
      } else {
        // Spark can't parse the day-of-week name, so skip "Mon ".
        to_timestamp(
          substring(col("created_at"), 5, 30),
          "MMM dd HH:mm:ss Z yyyy"
        )
      }
    }

    /** "retweet", "quote", "reply", or "original", checked in that order. */
    private def tweetType: Column = {
      if (isV2Data) {
        when(v2HasRef("retweeted"), "retweet")
          .when(v2HasRef("quoted"), "quote")
          .when(v2HasRef("replied_to"), "reply")
          .otherwise("original")
      } else {
        when(v1IsRetweet, "retweet")
          .when(
            coalesce(optional("is_quote_status"), lit(false)) === true ||
              optional("quoted_status_id_str").isNotNull,
            "quote"
          )
          .when(optional("in_reply_to_status_id_str").isNotNull, "reply")
          .otherwise("original")
      }
    }

    /** ID of the retweeted, quoted, or replied-to tweet, matching tweetType. */
    private def referencedTweetId: Column = {
      if (isV2Data) {
        when(v2HasRef("retweeted"), v2RefField("retweeted", "id"))
          .when(v2HasRef("quoted"), v2RefField("quoted", "id"))
          .when(v2HasRef("replied_to"), v2RefField("replied_to", "id"))
          .cast(StringType)
      } else {
        val t = tweetType
        when(t === "retweet", optional("retweeted_status.id_str"))
          .when(t === "quote", optional("quoted_status_id_str"))
          .when(t === "reply", optional("in_reply_to_status_id_str"))
          .cast(StringType)
      }
    }

    // Tweets.

    /** Creates a DataFrame with one row per tweet and the most commonly
      * needed fields, ready for analysis.
      *
      * Columns (v1.1): id_str, created_at, user_id_str, screen_name, text,
      * lang, source, tweet_type, referenced_tweet_id, retweet_count,
      * favorite_count, reply_count, quote_count.
      *
      * Columns (v2): id, created_at, author_id, username, text, lang, source,
      * tweet_type, referenced_tweet_id, retweet_count, like_count,
      * reply_count, quote_count.
      *
      * "text" is the full text, "created_at" is a timestamp, and "tweet_type"
      * is "original", "retweet", "quote", or "reply". Counts are Twitter's
      * totals when the tweet was collected, and null if absent.
      *
      * @return a DataFrame with one row per tweet.
      */
    def tweets: DataFrame = {
      if (isV2Data) {
        df.select(
          tweetId,
          createdAt.as("created_at"),
          coalesce(optional("author_id"), optional("author.id"))
            .cast(StringType)
            .as("author_id"),
          optional("author.username").cast(StringType).as("username"),
          fullText.as("text"),
          optional("lang").cast(StringType).as("lang"),
          optional("source").cast(StringType).as("source"),
          tweetType.as("tweet_type"),
          referencedTweetId.as("referenced_tweet_id"),
          optional("public_metrics.retweet_count")
            .cast(LongType)
            .as("retweet_count"),
          optional("public_metrics.like_count").cast(LongType).as("like_count"),
          optional("public_metrics.reply_count")
            .cast(LongType)
            .as("reply_count"),
          optional("public_metrics.quote_count")
            .cast(LongType)
            .as("quote_count")
        )
      } else {
        df.select(
          tweetId,
          createdAt.as("created_at"),
          optional("user.id_str").cast(StringType).as("user_id_str"),
          optional("user.screen_name").cast(StringType).as("screen_name"),
          fullText.as("text"),
          optional("lang").cast(StringType).as("lang"),
          optional("source").cast(StringType).as("source"),
          tweetType.as("tweet_type"),
          referencedTweetId.as("referenced_tweet_id"),
          optional("retweet_count").cast(LongType).as("retweet_count"),
          optional("favorite_count").cast(LongType).as("favorite_count"),
          optional("reply_count").cast(LongType).as("reply_count"),
          optional("quote_count").cast(LongType).as("quote_count")
        )
      }
    }

    /** Creates a DataFrame that removes duplicate tweets (same tweet ID),
      * keeping one copy of each.
      *
      * @return original DataFrame with duplicate tweets removed.
      */
    def dedupe: DataFrame = df.dropDuplicates(idColumn)

    // Extraction. Every method returns the tweet ID as its first column.

    /** Creates a DataFrame of Tweet IDs.
      *
      * @return a DataFrame of tweet IDs ("id_str" for v1.1, "id" for v2).
      */
    def ids: DataFrame = df.select(tweetId)

    /** Creates a DataFrame of the BCP 47 language identifier corresponding
      *  to the machine-detected language.
      *
      * @return a DataFrame of tweet ID and "lang".
      */
    def language: DataFrame = df.select(tweetId, col("lang"))

    /** Creates a DataFrame of Twitter User Info.
      *
      * The user's own ID is "user_id_str" (v1.1) or "author_id" (v2), so it
      * doesn't clash with the tweet ID.
      *
      * @return a DataFrame of tweet ID and the posting user's details.
      * @throws IllegalArgumentException if neither v1 nor v2 user fields exist.
      */
    def userInfo: DataFrame = {
      val columnsV1 = Seq(
        "user.favourites_count" -> "favourites_count",
        "user.followers_count" -> "followers_count",
        "user.friends_count" -> "friends_count",
        "user.id_str" -> "user_id_str",
        "user.location" -> "location",
        "user.name" -> "name",
        "user.screen_name" -> "screen_name",
        "user.statuses_count" -> "statuses_count",
        "user.verified" -> "verified"
      )

      val columnsV2 = Seq(
        "author.public_metrics.followers_count" -> "followers_count",
        "author.public_metrics.following_count" -> "following_count",
        "author.id" -> "author_id",
        "author.location" -> "location",
        "author.name" -> "name",
        "author.username" -> "username",
        "author.public_metrics.tweet_count" -> "tweet_count",
        "author.verified" -> "verified"
      )

      val existing =
        (if (isV2Data) columnsV2 else columnsV1).filter(c => hasColumn(c._1))

      if (existing.nonEmpty) {
        df.select(tweetId +: existing.map { case (path, name) =>
          col(path).as(name)
        }: _*)
      } else {
        throw new IllegalArgumentException(
          "userInfo: no user fields found; expected a v1 \"user\" or v2 \"author\" struct"
        )
      }
    }

    /** Creates a DataFrame of Tweet text.
      *
      * The text is the full, untruncated text: v1.1 "extended_tweet" and
      * "full_text" and v2 "note_tweet" are used when present. Retweets get
      * "RT @user: " followed by the full text of the retweeted tweet.
      *
      * @return a DataFrame of tweet ID and "text".
      * @throws IllegalArgumentException if the data has no text fields.
      */
    def text: DataFrame = {
      if (Seq("full_text", "text").exists(hasColumn)) {
        df.select(tweetId, fullText.as("text"))
      } else {
        throw new IllegalArgumentException(
          "text: no text fields found; expected \"full_text\" or \"text\""
        )
      }
    }

    /** Creates a DataFrame of Tweet times.
      *
      * @return a DataFrame of tweet ID and "created_at" as a timestamp.
      */
    def times: DataFrame = df.select(tweetId, createdAt.as("created_at"))

    /** Creates a DataFrame of tweet sources.
      *
      * @return a DataFrame of tweet ID and "source".
      */
    def sources: DataFrame = df.select(tweetId, col("source"))

    /** Creates a DataFrame of Hashtags, one row per hashtag use.
      *
      * Handles both v1 ("text") and v2 ("tag") hashtag entities.
      *
      * @return a DataFrame of tweet ID and "hashtags".
      */
    def hashtags: DataFrame = {
      Seq("entities.hashtags.text", "entities.hashtags.tag").find(
        hasColumn
      ) match {
        case Some(field) =>
          df.select(tweetId, explode(col(field)).as("hashtags"))
        case None => emptyStrings(idColumn, "hashtags")
      }
    }

    /** Creates a DataFrame of Urls.
      *
      * Each URL entity contributes one row per available form: the t.co
      * "url", the "expanded_url", and (if present) the "unshortened_url".
      * The "url_type" column says which form each row is.
      *
      * @return a DataFrame of tweet ID, "url", and "url_type".
      */
    def urls: DataFrame = {
      Seq("url", "expanded_url", "unshortened_url")
        .filter(field => hasColumn(s"entities.urls.$field"))
        .map { field =>
          df.select(
            tweetId,
            explode(col(s"entities.urls.$field")).as("url"),
            lit(field).as("url_type")
          )
        }
        .reduceOption(_ union _)
        .map(_.where(col("url").isNotNull))
        .getOrElse(emptyStrings(idColumn, "url", "url_type"))
    }

    /** Media items attached to v2 tweets of the given type, one per row in a
      * "media" column alongside the tweet ID.
      */
    private def v2Media(mediaType: String): DataFrame =
      df.select(tweetId, explode(col("attachments.media")).as("media"))
        .filter(col("media.type") === mediaType)

    /** URLs from v1 "extended_entities" media, for tweets containing media of
      * the given type.
      */
    private def v1MediaUrls(mediaType: String, name: String): DataFrame = {
      if (hasColumn("extended_entities.media")) {
        df.where(array_contains(col("extended_entities.media.type"), mediaType))
          .select(
            tweetId,
            explode(col("extended_entities.media.media_url_https")).as(name)
          )
      } else {
        emptyStrings(idColumn, name)
      }
    }

    /** Creates a DataFrame of animated GIF URLs.
      *
      * For v1 and v2 alike this is the GIF's preview image URL.
      *
      * @return a DataFrame of tweet ID and "animated_gif_url".
      */
    def animatedGifUrls: DataFrame = {
      if (!isV2Data) {
        v1MediaUrls("animated_gif", "animated_gif_url")
      } else if (hasColumn("attachments.media.preview_image_url")) {
        v2Media("animated_gif")
          .select(
            tweetId,
            col("media.preview_image_url").as("animated_gif_url")
          )
      } else {
        emptyStrings(idColumn, "animated_gif_url")
      }
    }

    /** Creates a DataFrame of image URLs.
      *
      * @return a DataFrame of tweet ID and "image_url".
      */
    def imageUrls: DataFrame = {
      if (!isV2Data) {
        v1MediaUrls("photo", "image_url")
      } else if (hasColumn("attachments.media.url")) {
        v2Media("photo").select(tweetId, col("media.url").as("image_url"))
      } else {
        emptyStrings(idColumn, "image_url")
      }
    }

    /** Creates a DataFrame of video URLs.
      *
      * Returns every variant (bit rate / format) URL of each video.
      *
      * @return a DataFrame of tweet ID and "video_url".
      */
    def videoUrls: DataFrame = {
      if (!isV2Data) {
        if (hasColumn("extended_entities.media.video_info.variants")) {
          df.where(array_contains(col("extended_entities.media.type"), "video"))
            .select(
              tweetId,
              explode(col("extended_entities.media.video_info.variants"))
                .as("variants")
            )
            .select(tweetId, explode(col("variants.url")).as("video_url"))
        } else {
          emptyStrings(idColumn, "video_url")
        }
      } else if (hasColumn("attachments.media.variants")) {
        v2Media("video").select(
          tweetId,
          explode(col("media.variants.url")).as("video_url")
        )
      } else {
        emptyStrings(idColumn, "video_url")
      }
    }

    /** Creates a DataFrame of media URLs (images, videos, animated GIFs).
      *
      * @return a DataFrame of tweet ID and "media_url": the rows of
      *   imageUrls, then videoUrls, then animatedGifUrls.
      */
    def mediaUrls: DataFrame = {
      val animatedGifUrls = this.animatedGifUrls
        .withColumnRenamed("animated_gif_url", "media_url")
      val imageUrls = this.imageUrls
        .withColumnRenamed("image_url", "media_url")
      val videoUrls = this.videoUrls
        .withColumnRenamed("video_url", "media_url")

      imageUrls
        .union(videoUrls)
        .union(animatedGifUrls)
    }

    // Interactions.

    /** Creates a DataFrame of interactions between users: one row per
      * mention, retweet, quote, or reply.
      *
      * Columns (v1.1): id_str, user_id_str, screen_name, interaction_type,
      * target_user_id_str, target_screen_name.
      *
      * Columns (v2): id, author_id, username, interaction_type,
      * target_author_id, target_username.
      *
      * "interaction_type" is "mention", "retweet", "quote", or "reply".
      * Retweets produce only a retweet row, not mention rows for the users
      * mentioned in the retweeted text.
      *
      * @return a DataFrame of user-to-user interactions.
      */
    def interactions: DataFrame =
      if (isV2Data) v2Interactions else v1Interactions

    private def v1Interactions: DataFrame = {
      val source = Seq(
        tweetId,
        col("user.id_str").as("user_id_str"),
        col("user.screen_name").as("screen_name")
      )
      def edges(
          rows: DataFrame,
          kind: String,
          targetId: Column,
          targetName: Column
      ): DataFrame =
        rows.select(
          source ++ Seq(
            lit(kind).as("interaction_type"),
            targetId.cast(StringType).as("target_user_id_str"),
            targetName.cast(StringType).as("target_screen_name")
          ): _*
        )

      val notRetweet = not(v1IsRetweet)
      val parts = Seq(
        if (hasColumn("entities.user_mentions.id_str")) {
          Some(
            df.where(notRetweet)
              .select(
                source :+ explode(col("entities.user_mentions")).as("m"): _*
              )
              .select(
                col("id_str"),
                col("user_id_str"),
                col("screen_name"),
                lit("mention").as("interaction_type"),
                col("m.id_str").cast(StringType).as("target_user_id_str"),
                col("m.screen_name").cast(StringType).as("target_screen_name")
              )
          )
        } else None,
        if (hasColumn("retweeted_status.user.id_str")) {
          Some(
            edges(
              df.where(v1IsRetweet),
              "retweet",
              col("retweeted_status.user.id_str"),
              col("retweeted_status.user.screen_name")
            )
          )
        } else None,
        if (hasColumn("quoted_status.user.id_str")) {
          Some(
            edges(
              df.where(notRetweet && col("quoted_status").isNotNull),
              "quote",
              col("quoted_status.user.id_str"),
              col("quoted_status.user.screen_name")
            )
          )
        } else None,
        if (hasColumn("in_reply_to_user_id_str")) {
          Some(
            edges(
              df.where(col("in_reply_to_user_id_str").isNotNull),
              "reply",
              col("in_reply_to_user_id_str"),
              optional("in_reply_to_screen_name")
            )
          )
        } else None
      ).flatten

      parts
        .reduceOption(_ union _)
        .getOrElse(
          emptyStrings(
            "id_str",
            "user_id_str",
            "screen_name",
            "interaction_type",
            "target_user_id_str",
            "target_screen_name"
          )
        )
    }

    private def v2Interactions: DataFrame = {
      val source = Seq(
        tweetId,
        coalesce(optional("author_id"), optional("author.id"))
          .cast(StringType)
          .as("author_id"),
        optional("author.username").cast(StringType).as("username")
      )
      val sourceNames = Seq(col("id"), col("author_id"), col("username"))

      val referenced = if (hasColumn("referenced_tweets.type")) {
        val refAuthor = (field: String) =>
          if (hasColumn(s"referenced_tweets.author.$field"))
            col(s"r.author.$field")
          else lit(null)
        Some(
          df.select(
            source ++ Seq(
              explode(col("referenced_tweets")).as("r"),
              optional("in_reply_to_user_id").as("reply_to")
            ): _*
          ).select(
            sourceNames ++ Seq(
              when(col("r.type") === "retweeted", "retweet")
                .when(col("r.type") === "quoted", "quote")
                .when(col("r.type") === "replied_to", "reply")
                .as("interaction_type"),
              coalesce(
                refAuthor("id"),
                when(col("r.type") === "replied_to", col("reply_to"))
              ).cast(StringType).as("target_author_id"),
              refAuthor("username").cast(StringType).as("target_username")
            ): _*
          ).where(
            col("interaction_type").isNotNull &&
              col("target_author_id").isNotNull
          )
        )
      } else None

      val mentions = if (hasColumn("entities.mentions.id")) {
        Some(
          df.where(not(v2HasRef("retweeted")))
            .select(source :+ explode(col("entities.mentions")).as("m"): _*)
            .select(
              sourceNames ++ Seq(
                lit("mention").as("interaction_type"),
                col("m.id").cast(StringType).as("target_author_id"),
                col("m.username").cast(StringType).as("target_username")
              ): _*
            )
        )
      } else None

      Seq(mentions, referenced).flatten
        .reduceOption(_ union _)
        .getOrElse(
          emptyStrings(
            "id",
            "author_id",
            "username",
            "interaction_type",
            "target_author_id",
            "target_username"
          )
        )
    }

    /** Creates a weighted graph of interactions between users, for network
      * analysis tools such as Gephi.
      *
      * Nodes are usernames (screen names in v1.1), or user IDs where the
      * name is unknown. Write it out with [[GraphML.write]], or as CSV for
      * Gephi's spreadsheet import.
      *
      * @return a DataFrame of "source", "target", "interaction_type", and
      *   "weight" (the number of such interactions), heaviest first.
      */
    def interactionGraph: DataFrame = {
      val (userId, userName, targetId, targetName) =
        if (isV2Data)
          ("author_id", "username", "target_author_id", "target_username")
        else
          (
            "user_id_str",
            "screen_name",
            "target_user_id_str",
            "target_screen_name"
          )
      interactions
        .select(
          coalesce(col(userName), col(userId)).as("source"),
          coalesce(col(targetName), col(targetId)).as("target"),
          col("interaction_type")
        )
        .where(col("source").isNotNull && col("target").isNotNull)
        .groupBy("source", "target", "interaction_type")
        .agg(count(lit(1)).as("weight"))
        .orderBy(desc("weight"), asc("source"), asc("target"))
    }

    // Filters.

    /** Creates a DataFrame that filters out sensitive tweets.
      *
      * A tweet is removed if it, or the tweet it retweets (v1), is flagged
      * "possibly_sensitive". Tweets where the flag is false or absent are kept.
      *
      * @return original DataFrame with sensitive tweets removed.
      */
    def removeSensitive: DataFrame = {
      Seq("possibly_sensitive", "retweeted_status.possibly_sensitive")
        .filter(hasColumn)
        .foldLeft(df) { (filtered, column) =>
          filtered.filter(not(coalesce(col(column), lit(false))))
        }
    }

    /** Creates a DataFrame that filters out retweets.
      *
      * Quotes and replies are kept; only retweets are removed.
      *
      * @return original DataFrame with retweets removed.
      */
    def removeRetweets: DataFrame = {
      if (isV2Data) {
        df.filter(not(v2HasRef("retweeted")))
      } else {
        df.filter(not(v1IsRetweet))
      }
    }

    /** Creates a DataFrame that filters out tweets from non-verified users.
      *
      * @return original DataFrame with non-verified users' tweets removed.
      */
    def removeNonVerified: DataFrame = {
      if (isV2Data) {
        df.filter(col("author.verified") === true)
      } else {
        df.filter(col("user.verified") === true)
      }
    }

    // Rankings.

    /** Extracts the most retweeted tweet IDs and their counts.
      *
      * Only tweets that appear as retweets in the data are included; the
      * count is Twitter's total when the retweet was collected.
      *
      * @return a DataFrame of "tweet_id" and "max_retweet_count".
      */
    def mostRetweeted: DataFrame = {
      if (isV2Data) {
        if (!hasColumn("referenced_tweets.type")) {
          emptyColumns(
            "tweet_id" -> StringType,
            "max_retweet_count" -> LongType
          )
        } else {
          df.filter(v2HasRef("retweeted"))
            .select(
              explode(col("referenced_tweets")).alias("referenced"),
              col("public_metrics.retweet_count").alias("retweet_count")
            )
            .filter(col("referenced.type") === "retweeted")
            .select(
              col("referenced.id").alias("tweet_id"),
              col("retweet_count")
            )
            .groupBy("tweet_id")
            .agg(max("retweet_count").alias("max_retweet_count"))
            .orderBy(desc("max_retweet_count"))
        }
      } else if (!hasColumn("retweeted_status")) {
        emptyColumns("tweet_id" -> StringType, "max_retweet_count" -> LongType)
      } else {
        df.filter(col("retweeted_status").isNotNull)
          .select(
            col("retweeted_status.id_str").alias("tweet_id"),
            col("retweeted_status.retweet_count").alias("retweet_count")
          )
          .groupBy("tweet_id")
          .agg(max("retweet_count").alias("max_retweet_count"))
          .orderBy(desc("max_retweet_count"))
      }
    }

    /** Extracts the most liked tweets.
      *
      * Includes the tweets in the data (other than retweets) and the tweets
      * they retweet or quote (and, for v2, reply to), with the highest like
      * count seen for each. Counts are Twitter's totals at collection time.
      *
      * @return a DataFrame of "tweet_id" and "max_like_count".
      */
    def mostLiked: DataFrame = {
      val candidates: Seq[DataFrame] = if (isV2Data) {
        Seq(
          if (hasColumn("public_metrics.like_count"))
            Some(
              df.where(not(v2HasRef("retweeted")))
                .select(
                  col("id").as("tweet_id"),
                  col("public_metrics.like_count").cast(LongType).as("likes")
                )
            )
          else None,
          if (hasColumn("referenced_tweets.public_metrics.like_count"))
            Some(
              df.select(explode(col("referenced_tweets")).as("r"))
                .select(
                  col("r.id").cast(StringType).as("tweet_id"),
                  col("r.public_metrics.like_count").cast(LongType).as("likes")
                )
            )
          else None
        ).flatten
      } else {
        Seq(
          if (hasColumn("favorite_count"))
            Some(
              df.where(not(v1IsRetweet))
                .select(
                  col("id_str").as("tweet_id"),
                  col("favorite_count").cast(LongType).as("likes")
                )
            )
          else None,
          if (hasColumn("retweeted_status.favorite_count"))
            Some(
              df.where(v1IsRetweet)
                .select(
                  col("retweeted_status.id_str").as("tweet_id"),
                  col("retweeted_status.favorite_count")
                    .cast(LongType)
                    .as("likes")
                )
            )
          else None,
          if (hasColumn("quoted_status.favorite_count"))
            Some(
              df.where(col("quoted_status").isNotNull)
                .select(
                  col("quoted_status.id_str").as("tweet_id"),
                  col("quoted_status.favorite_count").cast(LongType).as("likes")
                )
            )
          else None
        ).flatten
      }

      candidates
        .reduceOption(_ union _)
        .map(
          _.where(col("tweet_id").isNotNull)
            .groupBy("tweet_id")
            .agg(max("likes").as("max_like_count"))
            .orderBy(desc("max_like_count"), asc("tweet_id"))
        )
        .getOrElse(
          emptyColumns("tweet_id" -> StringType, "max_like_count" -> LongType)
        )
    }

    /** Extracts the tweets quoted most often in the data.
      *
      * The count is the number of quote tweets in the data, not Twitter's
      * total.
      *
      * @return a DataFrame of "tweet_id" and "times_quoted".
      */
    def mostQuoted: DataFrame = {
      val quotedIds: Option[DataFrame] = if (isV2Data) {
        if (hasColumn("referenced_tweets.id"))
          Some(
            df.select(explode(col("referenced_tweets")).as("r"))
              .where(col("r.type") === "quoted")
              .select(col("r.id").cast(StringType).as("tweet_id"))
          )
        else None
      } else {
        if (hasColumn("quoted_status_id_str"))
          Some(
            df.where(not(v1IsRetweet) && col("quoted_status_id_str").isNotNull)
              .select(col("quoted_status_id_str").as("tweet_id"))
          )
        else None
      }

      quotedIds
        .map(
          _.groupBy("tweet_id")
            .agg(count(lit(1)).as("times_quoted"))
            .orderBy(desc("times_quoted"), asc("tweet_id"))
        )
        .getOrElse(
          emptyColumns("tweet_id" -> StringType, "times_quoted" -> LongType)
        )
    }

    /** Extracts the users who posted the most tweets (including retweets)
      * in the data.
      *
      * @return a DataFrame of the user's ID and name ("id_str" and
      *   "screen_name" for v1.1, "id" and "username" for v2) and
      *   "tweet_count".
      */
    def mostActiveUsers: DataFrame = {
      val (userId, userName, idName, nameName) =
        if (isV2Data)
          (
            coalesce(optional("author_id"), optional("author.id")),
            optional("author.username"),
            "id",
            "username"
          )
        else
          (
            optional("user.id_str"),
            optional("user.screen_name"),
            "id_str",
            "screen_name"
          )
      df.select(
        userId.cast(StringType).as(idName),
        userName.cast(StringType).as(nameName)
      ).where(col(idName).isNotNull)
        .groupBy(idName)
        .agg(
          first(nameName, ignoreNulls = true).as(nameName),
          count(lit(1)).as("tweet_count")
        )
        .orderBy(desc("tweet_count"), asc(idName))
    }

    /** Extracts the users mentioned most often in the data. Mentions in
      * retweets are not counted.
      *
      * @return a DataFrame of the user's ID and name ("id_str" and
      *   "screen_name" for v1.1, "id" and "username" for v2) and
      *   "mention_count".
      */
    def mostMentioned: DataFrame = {
      val (targetId, targetName, idName, nameName) =
        if (isV2Data) ("target_author_id", "target_username", "id", "username")
        else
          ("target_user_id_str", "target_screen_name", "id_str", "screen_name")
      interactions
        .where(col("interaction_type") === "mention")
        .select(col(targetId).as(idName), col(targetName).as(nameName))
        .groupBy(idName)
        .agg(
          first(nameName, ignoreNulls = true).as(nameName),
          count(lit(1)).as("mention_count")
        )
        .orderBy(desc("mention_count"), asc(idName))
    }

    /** Extracts the web domains linked to most often.
      *
      * Uses each link's "unshortened_url" if present, otherwise its
      * "expanded_url", and drops a leading "www.". Every tweet that shares a
      * link counts, including retweets.
      *
      * @return a DataFrame of "domain" and "count".
      */
    def topDomains: DataFrame = {
      if (!hasColumn("entities.urls.expanded_url")) {
        emptyColumns("domain" -> StringType, "count" -> LongType)
      } else {
        val link =
          if (hasColumn("entities.urls.unshortened_url"))
            coalesce(col("u.unshortened_url"), col("u.expanded_url"))
          else col("u.expanded_url")
        df.select(explode(col("entities.urls")).as("u"))
          .select(link.cast(StringType).as("link"))
          .select(
            regexp_replace(
              lower(expr("parse_url(link, 'HOST')")),
              "^www\\.",
              ""
            ).as("domain")
          )
          .where(col("domain").isNotNull && col("domain") =!= "")
          .groupBy("domain")
          .agg(count(lit(1)).as("count"))
          .orderBy(desc("count"), asc("domain"))
      }
    }
  }
}
