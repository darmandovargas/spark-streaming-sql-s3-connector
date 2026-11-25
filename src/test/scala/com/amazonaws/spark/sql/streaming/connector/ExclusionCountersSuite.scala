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

import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import scala.collection.JavaConverters._

import org.scalatest.matchers.should.Matchers.convertToAnyShouldWrapper

import org.apache.spark.sql.connector.read.streaming.ReportsSourceMetrics

class ExclusionCountersSuite extends S3ConnectorTestBase {

  private val exclusions = PathExclusions.parse(Some("closed-bucket,egdp-bucket/apiary-,egdp-bucket/egdp-dev-"))

  test("a report has the entries that dropped something, the total of the period and the total since the start") {
    val counters = new ExclusionCounters(exclusions)
    counters.takeReport() shouldBe None

    (1 to 8).foreach(_ => counters.count("closed-bucket"))
    (1 to 12000).foreach(_ => counters.count("egdp-bucket/apiary-"))
    val first = counters.takeReport().get
    // the entry that dropped nothing (egdp-dev-) is not in the report
    first.period shouldBe Map("closed-bucket" -> 8L, "egdp-bucket/apiary-" -> 12000L)
    first.periodTotal shouldBe 12008L
    first.totalSinceStart shouldBe 12008L

    // nothing new: no report, so the log has no empty line
    counters.takeReport() shouldBe None

    counters.count("egdp-bucket/egdp-dev-")
    counters.count("egdp-bucket/apiary-")
    val second = counters.takeReport().get
    second.period shouldBe Map("egdp-bucket/egdp-dev-" -> 1L, "egdp-bucket/apiary-" -> 1L)
    second.totalSinceStart shouldBe 12010L
    counters.total shouldBe 12010L
  }

  test("the counters are bounded by the list: an entry that is not in it is ignored") {
    val counters = new ExclusionCounters(exclusions)
    counters.count("not-in-the-list")
    counters.count("egdp-bucket/apiary-1/some-key")
    counters.total shouldBe 0L
    counters.takeReport() shouldBe None
  }

  test("the line has the biggest entry first and only the entries that dropped something") {
    ExclusionCounters.format(Map("closed-bucket" -> 8L, "egdp-bucket/apiary-" -> 12000L)) shouldBe
      "egdp-bucket/apiary-: 12000, closed-bucket: 8"
    ExclusionCounters.format(Map("b" -> 5L, "a" -> 5L)) shouldBe "a: 5, b: 5"
    ExclusionCounters.format(Map.empty) shouldBe ""
  }

  test("the line of a commit and the line of a replayed batch have the count of each exclusion and the total") {
    val report = ExclusionReport(Map("closed-bucket" -> 8L, "egdp-bucket/apiary-" -> 12000L), 98765L)
    ExclusionCounters.periodLine(report) shouldBe
      "s3conn dropped 12008 notifications of excluded buckets or prefixes (egdp-bucket/apiary-: 12000, closed-bucket: 8); " +
      "98765 since the query started"
    ExclusionCounters.replayLine(Map("egdp-bucket/apiary-" -> 3L, "closed-bucket" -> 1L)) shouldBe
      "getBatch skips 4 files of excluded buckets or prefixes (egdp-bucket/apiary-: 3, closed-bucket: 1)"
  }

  test("logExcludedCounts is true unless it is set to false, and anything else is refused") {
    ExclusionCounters.parseLogCounts(None) shouldBe true
    ExclusionCounters.parseLogCounts(Some("")) shouldBe true
    ExclusionCounters.parseLogCounts(Some("true")) shouldBe true
    ExclusionCounters.parseLogCounts(Some(" TRUE ")) shouldBe true
    ExclusionCounters.parseLogCounts(Some("false")) shouldBe false
    ExclusionCounters.parseLogCounts(Some("False")) shouldBe false
    val e = intercept[IllegalArgumentException] { ExclusionCounters.parseLogCounts(Some("maybe")) }
    e.getMessage should include("spark.s3conn.logExcludedCounts")
    e.getMessage should include("true or false")
  }

  test("the snapshot has the running count of each entry that dropped something and does not reset it") {
    val counters = new ExclusionCounters(exclusions)
    counters.snapshot() shouldBe Map.empty

    (1 to 3).foreach(_ => counters.count("closed-bucket"))
    counters.count("egdp-bucket/apiary-")
    counters.snapshot() shouldBe Map("closed-bucket" -> 3L, "egdp-bucket/apiary-" -> 1L)
    // reading it twice gives the same: a progress event that is never reported loses nothing
    counters.snapshot() shouldBe Map("closed-bucket" -> 3L, "egdp-bucket/apiary-" -> 1L)

    // the log report takes its own period and leaves the running counts as they are
    counters.takeReport().get.period shouldBe Map("closed-bucket" -> 3L, "egdp-bucket/apiary-" -> 1L)
    counters.snapshot() shouldBe Map("closed-bucket" -> 3L, "egdp-bucket/apiary-" -> 1L)
    counters.count("closed-bucket")
    counters.snapshot() shouldBe Map("closed-bucket" -> 4L, "egdp-bucket/apiary-" -> 1L)
  }

  test("the source metrics have the total and the entries that dropped something, as strings") {
    val metrics = ExclusionCounters.sourceMetrics(Map("closed-bucket" -> 8L, "egdp-bucket/apiary-" -> 12000L))
    metrics.asScala shouldBe Map(
      "s3conn.excludedTotal" -> "12008",
      "s3conn.excludedEntry.closed-bucket" -> "8",
      "s3conn.excludedEntry.egdp-bucket/apiary-" -> "12000")
  }

  test("with a list but nothing dropped the source metrics have the total 0, and with no list they are empty") {
    val counters = new ExclusionCounters(exclusions)
    ExclusionCounters.sourceMetrics(counters.snapshot()).asScala shouldBe Map("s3conn.excludedTotal" -> "0")
    // no exclusions configured (the EGDP s3-logs-driver): nothing is added to the progress of the query
    new ExclusionCounters(PathExclusions.parse(None)).sourceMetricsOrEmpty().isEmpty shouldBe true
    new ExclusionCounters(PathExclusions.parse(Some(" , "))).sourceMetricsOrEmpty().isEmpty shouldBe true
    counters.sourceMetricsOrEmpty().asScala shouldBe Map("s3conn.excludedTotal" -> "0")
    counters.count("closed-bucket")
    counters.sourceMetricsOrEmpty().asScala shouldBe
      Map("s3conn.excludedTotal" -> "1", "s3conn.excludedEntry.closed-bucket" -> "1")
  }

  test("the source is a ReportsSourceMetrics, the interface Spark asks for the metrics it shows in the progress of the query") {
    classOf[ReportsSourceMetrics].isAssignableFrom(classOf[S3ConnectorSource[_]]) shouldBe true
  }

  test("the counts are exact when the consumer threads of the driver add while the driver reports") {
    val counters = new ExclusionCounters(exclusions)
    val threads = 8
    val perThread = 20000
    val pool = Executors.newFixedThreadPool(threads)
    val start = new CountDownLatch(1)
    val done = new CountDownLatch(threads)
    val entries = exclusions.entries
    try {
      (0 until threads).foreach { t =>
        pool.submit(new Runnable {
          override def run(): Unit = {
            start.await()
            (0 until perThread).foreach(i => counters.count(entries((t + i) % entries.size)))
            done.countDown()
          }
        })
      }
      start.countDown()
      // the driver reads and reports while the threads are still adding
      var reportedTotal = 0L
      while (!done.await(1, TimeUnit.MILLISECONDS)) {
        reportedTotal += counters.takeReport().map(_.periodTotal).getOrElse(0L)
      }
      reportedTotal += counters.takeReport().map(_.periodTotal).getOrElse(0L)
      reportedTotal shouldBe threads.toLong * perThread
      counters.total shouldBe threads.toLong * perThread
    } finally {
      pool.shutdownNow()
    }
  }
}
