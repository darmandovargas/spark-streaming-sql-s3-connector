/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.amazonaws.spark.sql.streaming.connector

/**
 * Buckets, or prefixes inside a bucket, whose files the connector never reads (spark.s3conn.excludePathPrefixes).
 * Used when another service already logs those prefixes: a notification of an excluded file is dropped when it is
 * received, and the file is not opened (so it cannot fail with a 403 either).
 *
 * @param byBucket bucket name to the key prefixes excluded in it; an empty prefix excludes the whole bucket
 */
final case class PathExclusions(byBucket: Map[String, Seq[String]]) {

  def isEmpty: Boolean = byBucket.isEmpty

  /** `path` is s3://bucket/key (s3a and s3n also work). */
  def isExcluded(path: String): Boolean = {
    if (byBucket.isEmpty) {
      false
    } else {
      val (bucket, key) = UnreadableFileHandler.splitPath(path)
      byBucket.get(bucket).exists(_.exists(key.startsWith))
    }
  }

  /**
   * The entry that excludes the path, as it is written in the option: `bucket`, or `bucket/prefix`. When several entries
   * match (a prefix inside another one) the longest prefix is the one that counts, so the count of each entry is exact.
   */
  def entryOf(path: String): Option[String] = {
    if (byBucket.isEmpty) {
      None
    } else {
      val (bucket, key) = UnreadableFileHandler.splitPath(path)
      byBucket.get(bucket).flatMap(_.filter(key.startsWith).sortBy(p => -p.length).headOption)
        .map(PathExclusions.entry(bucket, _))
    }
  }

  /** Every entry, sorted: the list that the counters of the exclusions are bounded by. */
  def entries: Seq[String] =
    byBucket.toSeq.sortBy(_._1).flatMap { case (b, ps) => ps.sorted.map(PathExclusions.entry(b, _)) }

  /**
   * Splits the items (the files of a batch that was planned before, or replayed after a restart) into the ones to read and
   * how many were left out for each entry.
   */
  def split[A](items: Seq[A])(path: A => String): (Seq[A], Map[String, Long]) = {
    if (byBucket.isEmpty) {
      (items, Map.empty)
    } else {
      val skipped = scala.collection.mutable.Map.empty[String, Long]
      val kept = items.filter { item =>
        entryOf(path(item)) match {
          case Some(entry) =>
            skipped(entry) = skipped.getOrElse(entry, 0L) + 1L
            false
          case None => true
        }
      }
      (kept, skipped.toMap)
    }
  }

  override def toString: String = entries.mkString(",")
}

object PathExclusions {

  val empty: PathExclusions = PathExclusions(Map.empty)

  /** `bucket`, or `bucket/prefix`: the way an entry is written in the option and in the logs. */
  private[connector] def entry(bucket: String, prefix: String): String =
    if (prefix.isEmpty) bucket else s"$bucket/$prefix"

  /**
   * Parses a comma separated list. Each entry is `bucket` (the whole bucket), or `bucket/prefix`, with an optional
   * `s3://`, `s3a://` or `s3n://` in front. The prefix is matched against the start of the object key, so
   * `logs-bucket/team-a-` excludes `team-a-1/x` and `team-a-2/y` but not `team-b/z`.
   */
  def parse(value: Option[String]): PathExclusions = {
    val entries = value.toSeq.flatMap(_.split(",")).map(_.trim).filter(_.nonEmpty)
    val pairs = entries.map { entry =>
      val noScheme = entry.indexOf("://") match {
        case -1 => entry
        case i => entry.substring(i + 3)
      }
      val slash = noScheme.indexOf('/')
      val (bucket, prefix) = if (slash < 0) (noScheme, "") else (noScheme.substring(0, slash), noScheme.substring(slash + 1))
      if (bucket.isEmpty) {
        throw new IllegalArgumentException(
          s"Invalid entry '$entry' in ${S3ConnectorSourceOptions.EXCLUDE_PATH_PREFIXES}: the bucket is missing")
      }
      bucket -> prefix
    }
    PathExclusions(pairs.groupBy(_._1).map { case (b, ps) => b -> ps.map(_._2).distinct })
  }
}
