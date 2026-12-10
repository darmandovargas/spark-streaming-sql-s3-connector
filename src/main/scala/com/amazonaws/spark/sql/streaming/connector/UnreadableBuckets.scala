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

import org.apache.spark.util.AccumulatorV2

/**
 * Counts the log files that the job could not read (403 / AccessDenied) for each source bucket, on the executors, so the
 * progress of the query can say which bucket they belong to and not only how many there were. It is a Spark accumulator:
 * each task adds to its own copy and the driver merges the copies when the task ends, as it does for the total of the
 * handler (a LongAccumulator). The map is not capped here: a task reads a bounded number of files, and the distinct
 * buckets of a query are bounded by the source buckets that exist (an account and a Region each), so a cap on the tasks'
 * copies would only make the counts depend on the order in which the tasks end. The size of the progress is bounded when
 * the metrics are built ([[UnreadableBuckets.sourceMetrics]]: the biggest buckets by name, the rest as `_other`).
 *
 * Not thread safe by itself in Spark, so every method here is synchronized: the readers of one task can run on several
 * threads.
 */
final class UnreadableBucketsAccumulator
  extends AccumulatorV2[String, Map[String, Long]] {

  private var counts: Map[String, Long] = Map.empty

  override def isZero: Boolean = synchronized(counts.isEmpty)

  override def copy(): UnreadableBucketsAccumulator = synchronized {
    val acc = new UnreadableBucketsAccumulator
    acc.counts = counts
    acc
  }

  override def reset(): Unit = synchronized { counts = Map.empty }

  /** Counts one unreadable file of the bucket (an empty name is counted as the other buckets). */
  override def add(bucket: String): Unit = synchronized { addCount(bucket, 1L) }

  override def merge(other: AccumulatorV2[String, Map[String, Long]]): Unit = {
    // a snapshot of the other one first, so the two locks are never held together
    val theirs = other.value
    synchronized { theirs.foreach { case (bucket, n) => addCount(bucket, n) } }
  }

  override def value: Map[String, Long] = synchronized(counts)

  private def addCount(bucket: String, n: Long): Unit = {
    val key = if (bucket.isEmpty) UnreadableBuckets.OtherKey else bucket
    counts = counts.updated(key, counts.getOrElse(key, 0L) + n)
  }
}

object UnreadableBuckets {

  /** Distinct buckets that the progress names; the smaller ones go to [[OtherKey]]. */
  val MaxBuckets = 200

  /**
   * Where the files of the buckets beyond the limit (and the ones without a name) are counted. It starts with an underscore, which no bucket name can
   * (a bucket name starts with a letter or a digit), so it never hides a real bucket.
   */
  val OtherKey = "_other"

  /** Key of the running total (every bucket) in the metrics of the source. */
  val MetricTotal = "s3conn.unreadableTotal"

  /** Prefix of the key of a bucket that has unreadable files in those metrics. */
  val MetricBucketPrefix = "s3conn.unreadableBucket."

  /**
   * The running counts as the metrics of the source: the total (also 0, so a query that parks or skips unreadable files
   * and has none says so) and one key for each bucket that has some. With more than `maxBuckets` buckets the progress
   * names the biggest ones (the name breaks a tie, so the choice does not depend on the order in which the tasks ended)
   * and adds the rest under [[OtherKey]]; the total is always exact. Values are strings because Spark's progress is.
   */
  def sourceMetrics(counts: Map[String, Long], maxBuckets: Int = MaxBuckets): java.util.Map[String, String] = {
    val named = counts.toSeq.filter(_._1 != OtherKey).sortBy { case (bucket, n) => (-n, bucket) }
    val kept = named.take(maxBuckets)
    val other = counts.getOrElse(OtherKey, 0L) + named.drop(maxBuckets).map(_._2).sum
    val shown = if (other > 0) kept :+ (OtherKey -> other) else kept
    val metrics = new java.util.LinkedHashMap[String, String]()
    metrics.put(MetricTotal, counts.values.sum.toString)
    shown.sortBy(_._1).foreach { case (bucket, n) => metrics.put(MetricBucketPrefix + bucket, n.toString) }
    metrics
  }

  /** The metrics of the source: the exclusions' and, when the job parks or skips unreadable files, these. */
  def merged(exclusions: java.util.Map[String, String], unreadable: Option[Map[String, Long]]): java.util.Map[String, String] =
    unreadable match {
      case None => exclusions
      case Some(counts) =>
        val metrics = new java.util.LinkedHashMap[String, String](exclusions)
        metrics.putAll(sourceMetrics(counts))
        metrics
    }
}
