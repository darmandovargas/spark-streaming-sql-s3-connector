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

import org.apache.spark.sql.test.SharedSparkSession

class UnreadableBucketsSuite extends S3ConnectorTestBase with SharedSparkSession {

  test("each unreadable file is counted under its bucket") {
    val acc = new UnreadableBucketsAccumulator()
    acc.isZero shouldBe true
    acc.add("bucket-a")
    acc.add("bucket-b")
    acc.add("bucket-a")
    acc.isZero shouldBe false
    acc.value shouldBe Map("bucket-a" -> 2L, "bucket-b" -> 1L)
    // reading it does not reset it
    acc.value shouldBe Map("bucket-a" -> 2L, "bucket-b" -> 1L)
  }

  test("merge adds the counts of another accumulator, copy is independent and reset empties it") {
    val a = new UnreadableBucketsAccumulator()
    val b = new UnreadableBucketsAccumulator()
    a.add("one"); a.add("one"); a.add("two")
    b.add("two"); b.add("three")
    a.merge(b)
    a.value shouldBe Map("one" -> 2L, "two" -> 2L, "three" -> 1L)
    b.value shouldBe Map("two" -> 1L, "three" -> 1L)

    val c = a.copy()
    c.add("one")
    c.value("one") shouldBe 3L
    a.value("one") shouldBe 2L

    a.reset()
    a.isZero shouldBe true
    a.value shouldBe Map.empty
  }

  test("the accumulator does not cap the buckets, so the counts do not depend on the order in which tasks end") {
    // The driver already has bucket-a; a task copy sees 300 other buckets before bucket-a. Nothing is moved to other.
    val driver = new UnreadableBucketsAccumulator()
    (1 to 5).foreach(_ => driver.add("bucket-a"))
    val task = new UnreadableBucketsAccumulator()
    (1 to 300).foreach(i => task.add(s"other-$i"))
    (1 to 3).foreach(_ => task.add("bucket-a"))
    driver.merge(task)
    driver.value("bucket-a") shouldBe 8L
    driver.value.size shouldBe 301
    driver.value.contains(UnreadableBuckets.OtherKey) shouldBe false
    driver.value.values.sum shouldBe 308L

    // the same copies merged in the other order give the same counts
    val reverse = new UnreadableBucketsAccumulator()
    reverse.merge(task)
    (1 to 5).foreach(_ => reverse.add("bucket-a"))
    reverse.value shouldBe driver.value
  }

  test("past the limit the metrics name the biggest buckets, break ties by name and add the rest under other") {
    val counts = Map("a" -> 5L, "b" -> 9L, "c" -> 1L, "d" -> 1L, "e" -> 7L, UnreadableBuckets.OtherKey -> 2L)
    val metrics = UnreadableBuckets.sourceMetrics(counts, maxBuckets = 3).asScala
    // total exact; b, e, a named; c and d (1 each) and the 2 that already were other: 4 under other
    metrics shouldBe Map(
      "s3conn.unreadableTotal" -> "25",
      "s3conn.unreadableBucket._other" -> "4",
      "s3conn.unreadableBucket.a" -> "5",
      "s3conn.unreadableBucket.b" -> "9",
      "s3conn.unreadableBucket.e" -> "7")
    // a tie at the limit goes to the name that sorts first
    val tie = UnreadableBuckets.sourceMetrics(Map("z" -> 2L, "m" -> 2L, "a" -> 2L), maxBuckets = 2).asScala
    tie.keySet shouldBe Set("s3conn.unreadableTotal", "s3conn.unreadableBucket.a", "s3conn.unreadableBucket.m", "s3conn.unreadableBucket._other")
    tie("s3conn.unreadableBucket._other") shouldBe "2"
    // with the limit not reached nothing is added under other
    UnreadableBuckets.sourceMetrics(Map("a" -> 1L), maxBuckets = 3).containsKey("s3conn.unreadableBucket._other") shouldBe false
  }

  test("an empty name goes to other, and other can never be a real bucket name") {
    val acc = new UnreadableBucketsAccumulator()
    acc.add("")
    acc.add(UnreadableBuckets.OtherKey)
    acc.value shouldBe Map(UnreadableBuckets.OtherKey -> 2L)
    // bucket names start with a letter or a digit
    UnreadableBuckets.OtherKey.head.isLetterOrDigit shouldBe false
  }

  test("the tasks of a Spark job add to their copy and the driver merges the copies, whatever order they end in") {
    val acc = new UnreadableBucketsAccumulator()
    spark.sparkContext.register(acc, "test-unreadable-buckets")
    spark.sparkContext.parallelize(Seq("a", "a", "b", "c", "a", "d", "b"), 4).foreach(b => acc.add(b))
    acc.value shouldBe Map("a" -> 3L, "b" -> 2L, "c" -> 1L, "d" -> 1L)
  }

  test("the source metrics have the total and the buckets that have unreadable files, as strings") {
    UnreadableBuckets.sourceMetrics(Map("bucket-a" -> 2L, "bucket-b" -> 1L)).asScala shouldBe Map(
      "s3conn.unreadableTotal" -> "3",
      "s3conn.unreadableBucket.bucket-a" -> "2",
      "s3conn.unreadableBucket.bucket-b" -> "1")
    // nothing unreadable yet but the job parks or skips them: the total says 0
    UnreadableBuckets.sourceMetrics(Map.empty).asScala shouldBe Map("s3conn.unreadableTotal" -> "0")
  }

  test("the metrics of the source are the exclusions' and, only when the job parks or skips, the unreadable files'") {
    val exclusions = ExclusionCounters.sourceMetrics(Map("closed-bucket" -> 8L))
    // action fail: no accumulator, the progress is the one of the exclusions (the same map)
    UnreadableBuckets.merged(exclusions, None) should be theSameInstanceAs exclusions
    val empty = java.util.Collections.emptyMap[String, String]()
    UnreadableBuckets.merged(empty, None).isEmpty shouldBe true

    UnreadableBuckets.merged(exclusions, Some(Map("bucket-a" -> 2L))).asScala shouldBe Map(
      "s3conn.excludedTotal" -> "8",
      "s3conn.excludedEntry.closed-bucket" -> "8",
      "s3conn.unreadableTotal" -> "2",
      "s3conn.unreadableBucket.bucket-a" -> "2")
    UnreadableBuckets.merged(empty, Some(Map.empty)).asScala shouldBe Map("s3conn.unreadableTotal" -> "0")
    // the exclusions' map is not changed by the merge
    exclusions.asScala shouldBe Map("s3conn.excludedTotal" -> "8", "s3conn.excludedEntry.closed-bucket" -> "8")
  }

  test("the counts are exact when several threads of one task add at the same time") {
    val acc = new UnreadableBucketsAccumulator()
    val threads = 8
    val perThread = 5000
    val pool = Executors.newFixedThreadPool(threads)
    val start = new CountDownLatch(1)
    val done = new CountDownLatch(threads)
    try {
      (0 until threads).foreach { t =>
        pool.execute(new Runnable {
          override def run(): Unit = {
            start.await()
            (1 to perThread).foreach(i => acc.add(if (i % 2 == 0) "even" else s"odd-$t"))
            done.countDown()
          }
        })
      }
      start.countDown()
      done.await(30, TimeUnit.SECONDS) shouldBe true
    } finally pool.shutdownNow()
    acc.value.values.sum shouldBe threads.toLong * perThread
    acc.value("even") shouldBe threads.toLong * perThread / 2
  }
}
