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

import java.util.concurrent.atomic.LongAdder

/** What was dropped since the last report, for each entry, and the total since the query started. */
final case class ExclusionReport(period: Map[String, Long], totalSinceStart: Long) {
  def periodTotal: Long = period.values.sum
}

/**
 * Counts the notifications that the exclusions dropped, for each entry of the list, so the log says which bucket or prefix
 * they belong to and not only how many there were. The counters are bounded by the list (one per entry, none is created
 * for a path), and thread safe: the consumer threads of the driver add to them while the driver reads them. The files of an
 * excluded entry are never opened, so nothing runs on the executors for them.
 */
final class ExclusionCounters(exclusions: PathExclusions) {

  private val counters: Map[String, LongAdder] = exclusions.entries.map(e => e -> new LongAdder).toMap
  private var reported: Map[String, Long] = counters.keys.map(_ -> 0L).toMap

  /** Counts one dropped notification of the entry (an entry that is not in the list is ignored). */
  def count(entry: String): Unit = counters.get(entry).foreach(_.increment())

  def total: Long = counters.values.map(_.sum).sum

  /**
   * The running count of each entry that has dropped something since the query started. It resets nothing, so it can be
   * read as often as Spark asks for the metrics of the source (also by a progress event that is never reported).
   */
  def snapshot(): Map[String, Long] = counters.flatMap { case (entry, adder) =>
    val n = adder.sum
    if (n > 0) Some(entry -> n) else None
  }

  /**
   * The metrics of the source for the progress of the query (see ReportsSourceMetrics): empty when no exclusion is
   * configured, so a query without exclusions has nothing added to its progress.
   */
  def sourceMetricsOrEmpty(): java.util.Map[String, String] =
    if (counters.isEmpty) java.util.Collections.emptyMap[String, String]() else ExclusionCounters.sourceMetrics(snapshot())

  /** The counts since the last report, with the entries that have none left out, or None if nothing was dropped. */
  def takeReport(): Option[ExclusionReport] = synchronized {
    val now = counters.map { case (entry, adder) => entry -> adder.sum }
    val period = now.flatMap { case (entry, n) =>
      val d = n - reported.getOrElse(entry, 0L)
      if (d > 0) Some(entry -> d) else None
    }
    reported = now
    if (period.isEmpty) None else Some(ExclusionReport(period, now.values.sum))
  }
}

object ExclusionCounters {

  /** Key of the running total (every entry) in the metrics of the source. */
  val MetricTotal = "s3conn.excludedTotal"

  /** Prefix of the key of an entry (`bucket` or `bucket/prefix`) that has dropped something in those metrics. */
  val MetricEntryPrefix = "s3conn.excludedEntry."

  /**
   * The running counts as the metrics of the source: the total (also 0, so a query with exclusions that dropped nothing
   * says so) and one key for each entry that dropped something. Values are strings because Spark's progress is.
   */
  def sourceMetrics(counts: Map[String, Long]): java.util.Map[String, String] = {
    val metrics = new java.util.LinkedHashMap[String, String]()
    metrics.put(MetricTotal, counts.values.sum.toString)
    counts.toSeq.sortBy(_._1).foreach { case (entry, n) => metrics.put(MetricEntryPrefix + entry, n.toString) }
    metrics
  }

  /** spark.s3conn.logExcludedCounts: true when it is not set. */
  def parseLogCounts(value: Option[String]): Boolean = value.map(_.trim.toLowerCase(java.util.Locale.ROOT)) match {
    case None | Some("") | Some("true") => true
    case Some("false") => false
    case Some(other) => throw new IllegalArgumentException(
      s"Invalid value '$other' for ${S3ConnectorSourceOptions.LOG_EXCLUDED_COUNTS}, must be true or false")
  }

  /** The line of every commit: what each exclusion dropped since the last one, and the total since the query started. */
  def periodLine(report: ExclusionReport): String =
    s"s3conn dropped ${report.periodTotal} notifications of excluded buckets or prefixes (${format(report.period)}); " +
      s"${report.totalSinceStart} since the query started"

  /** The line of a batch that was planned before (or replayed after a restart) and has files of an excluded entry. */
  def replayLine(skipped: Map[String, Long]): String =
    s"getBatch skips ${skipped.values.sum} files of excluded buckets or prefixes (${format(skipped)})"

  /** "entry: n, entry: n", the biggest first, so the line stays short and says first what matters. */
  def format(counts: Map[String, Long]): String =
    counts.toSeq.sortBy { case (entry, n) => (-n, entry) }.map { case (entry, n) => s"$entry: $n" }.mkString(", ")
}
