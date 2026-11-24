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
