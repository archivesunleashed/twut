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
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{
  array_contains,
  coalesce,
  col,
  desc,
  explode,
  lit,
  max,
  not
}
import org.apache.spark.sql.types.StringType

/**
  * Package object which supplies implicits to augment generic DataFrames with twut-specific transformations.
  */
package object archivesunleashed {

  /** Implicit class to add Twitter-specific transformations to DataFrames. */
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

    /** Creates a DataFrame of Tweet IDs.
      *
      * Handles both v1 ("id_str") and v2 ("id") Twitter data.
      *
      * @return a single-column DataFrame containing Twitter IDs.
      */
    def ids: DataFrame = {
      if (isV2Data) {
        df.select("id")
      } else {
        df.select("id_str")
      }
    }

    /** Creates a DataFrame of the BCP 47 language identifier corresponding
      *  to the machine-detected language.
      *
      * @return a single-column DataFrame containing the BCP 47 language identifier
      *   corresponding to the machine-detected language.
      */
    def language: DataFrame = {
      df.select(
        "lang"
      )
    }

    /** Creates a DataFrame of Twitter User Info.
      *
      * Handles both v1 and v2 Twitter data by checking the appropriate user information structures.
      *
      * @return a multi-column DataFrame containing Twitter user info.
      * @throws IllegalArgumentException if neither v1 nor v2 user fields exist.
      */
    def userInfo: DataFrame = {
      val columnsV1 = Seq(
        "user.favourites_count",
        "user.followers_count",
        "user.friends_count",
        "user.id_str",
        "user.location",
        "user.name",
        "user.screen_name",
        "user.statuses_count",
        "user.verified"
      )

      val columnsV2 = Seq(
        "author.favourites_count",
        "author.public_metrics.followers_count",
        "author.public_metrics.following_count",
        "author.id",
        "author.location",
        "author.name",
        "author.username",
        "author.public_metrics.tweet_count",
        "author.verified"
      )

      val existingColumnsV1 = columnsV1.filter(hasColumn)
      val existingColumnsV2 = columnsV2.filter(hasColumn)

      if (existingColumnsV1.nonEmpty) {
        df.select(existingColumnsV1.map(df.col): _*)
      } else if (existingColumnsV2.nonEmpty) {
        df.select(existingColumnsV2.map(df.col): _*)
      } else {
        throw new IllegalArgumentException(
          "userInfo: no user fields found; expected a v1 \"user\" or v2 \"author\" struct"
        )
      }
    }

    /** Creates a DataFrame of Tweet text.
      *
      * Handles both v1 and flattened v2 Twitter data; both keep the text in
      * top-level "full_text" and/or "text" fields.
      *
      * @return a single column or two columns (text, and full-text) containing Tweet text.
      * @throws IllegalArgumentException if neither text field exists.
      */
    def text: DataFrame = {
      val existingColumns = Seq("full_text", "text").filter(hasColumn)

      if (existingColumns.nonEmpty) {
        df.select(existingColumns.map(df.col): _*)
      } else {
        throw new IllegalArgumentException(
          "text: no text fields found; expected \"full_text\" or \"text\""
        )
      }
    }

    /** Creates a DataFrame of Tweet times.
      *
      * @param df.DataFrame of line-oriented Twitter JSON
      * @return a single-column DataFrame containing UTC Tweet times.
      */
    def times: DataFrame = {
      df.select(
        "created_at"
      )
    }

    /** Creates a DataFrame of Hashtags.
      *
      * Handles both v1 ("text") and v2 ("tag") hashtag entities.
      *
      * @return a single-column DataFrame containing Hashtags.
      */
    def hashtags: DataFrame = {
      Seq("entities.hashtags.text", "entities.hashtags.tag").find(
        hasColumn
      ) match {
        case Some(field) => df.select(explode(col(field)).as("hashtags"))
        case None        => emptyStrings("hashtags")
      }
    }

    /** Creates a DataFrame of Urls.
      *
      * Each URL entity contributes one row per available form: the t.co
      * "url", the "expanded_url", and (if present) the "unshortened_url".
      * The "url_type" column says which form each row is.
      *
      * @return a two-column DataFrame of "url" and "url_type".
      */
    def urls: DataFrame = {
      Seq("url", "expanded_url", "unshortened_url")
        .filter(field => hasColumn(s"entities.urls.$field"))
        .map { field =>
          df.select(
            explode(col(s"entities.urls.$field")).as("url"),
            lit(field).as("url_type")
          )
        }
        .reduceOption(_ union _)
        .getOrElse(emptyStrings("url", "url_type"))
    }

    /** Creates a DataFrame of tweet sources.
      *
      * @return a single-column DataFrame containing tweet sources.
      */
    def sources: DataFrame = df.select("source")

    /** Returns an empty DataFrame of string columns, used when the field a
      * method extracts is absent from the data.
      */
    private def emptyStrings(names: String*): DataFrame =
      df.select(names.map(lit(null).cast(StringType).as(_)): _*)
        .where(lit(false))

    /** Media items attached to v2 tweets of the given type, one per row in a
      * "media" column.
      */
    private def v2Media(mediaType: String): DataFrame =
      df.select(explode(col("attachments.media")).as("media"))
        .filter(col("media.type") === mediaType)

    /** URLs from v1 "extended_entities" media, for tweets containing media of
      * the given type.
      */
    private def v1MediaUrls(mediaType: String, name: String): DataFrame = {
      if (hasColumn("extended_entities.media")) {
        df.where(array_contains(col("extended_entities.media.type"), mediaType))
          .select(
            explode(col("extended_entities.media.media_url_https")).as(name)
          )
      } else {
        emptyStrings(name)
      }
    }

    /** Creates a DataFrame of animated GIF URLs.
      *
      * For v1 and v2 alike this is the GIF's preview image URL.
      *
      * @return a single-column DataFrame containing animated GIF URLs.
      */
    def animatedGifUrls: DataFrame = {
      if (!isV2Data) {
        v1MediaUrls("animated_gif", "animated_gif_url")
      } else if (hasColumn("attachments.media.preview_image_url")) {
        v2Media("animated_gif")
          .select(col("media.preview_image_url").as("animated_gif_url"))
      } else {
        emptyStrings("animated_gif_url")
      }
    }

    /** Creates a DataFrame of image URLs.
      *
      * @return a single-column DataFrame containing image URLs.
      */
    def imageUrls: DataFrame = {
      if (!isV2Data) {
        v1MediaUrls("photo", "image_url")
      } else if (hasColumn("attachments.media.url")) {
        v2Media("photo").select(col("media.url").as("image_url"))
      } else {
        emptyStrings("image_url")
      }
    }

    /** Creates a DataFrame of video URLs.
      *
      * Returns every variant (bit rate / format) URL of each video.
      *
      * @return a single-column DataFrame containing video URLs.
      */
    def videoUrls: DataFrame = {
      if (!isV2Data) {
        if (hasColumn("extended_entities.media.video_info.variants")) {
          df.where(array_contains(col("extended_entities.media.type"), "video"))
            .select(
              explode(col("extended_entities.media.video_info.variants"))
                .as("variants")
            )
            .select(explode(col("variants.url")).as("video_url"))
        } else {
          emptyStrings("video_url")
        }
      } else if (hasColumn("attachments.media.variants")) {
        v2Media("video").select(
          explode(col("media.variants.url")).as("video_url")
        )
      } else {
        emptyStrings("video_url")
      }
    }

    /** Creates a DataFrame of media URLs (images, videos, animated GIFs).
      *
      * Handles both v1 and v2 Twitter data by checking for media in
      * the appropriate structures for GIFs, images, and videos.
      *
      * @return a single-column DataFrame containing media URLs.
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
        if (hasColumn("referenced_tweets")) {
          df.filter(
            col("referenced_tweets").isNull
              || !array_contains(col("referenced_tweets.type"), "retweeted")
          )
        } else {
          df
        }
      } else if (hasColumn("retweeted_status")) {
        df.filter(col("retweeted_status").isNull)
      } else {
        df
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

    /** Extracts the most retweeted tweet IDs and their counts.
      *
      * Handles both Twitter v1 and v2 schemas.
      *
      * @return a DataFrame containing tweet IDs and their retweet counts.
      */
    def mostRetweeted: DataFrame = {
      if (isV2Data) {
        df.filter(array_contains(col("referenced_tweets.type"), "retweeted"))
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
  }
}
