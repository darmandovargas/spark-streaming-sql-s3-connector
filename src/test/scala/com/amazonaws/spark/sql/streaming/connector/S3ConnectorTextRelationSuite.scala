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

import java.io.{File, FileOutputStream}
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{AccessDeniedException, Files}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.GZIPOutputStream

import scala.collection.JavaConverters._

import com.amazonaws.spark.sql.streaming.connector.TestUtils.withTestTempDir
import org.apache.hadoop.fs.{FileStatus, FSDataInputStream, FSInputStream, Path, RawLocalFileSystem}
import org.scalatest.matchers.should.Matchers.convertToAnyShouldWrapper

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.datasources.{DataSource, LogicalRelation}
import org.apache.spark.sql.streaming.connector.s3.S3SparkUtils
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}

class CountingFileSystem extends RawLocalFileSystem {
  override def getScheme: String = "countfs"
  override def getUri: URI = URI.create("countfs:///")

  override def listStatus(f: Path): Array[FileStatus] = {
    CountingFileSystem.lists.incrementAndGet()
    super.listStatus(f)
  }
}

object CountingFileSystem {
  val lists = new AtomicInteger(0)
}

// Local file system that answers like S3 does for a role without permission: 403 when the file is opened (names that
// start with denied-open), or only at the first read, which is what S3A does with a known size (denied-read).
// broken-open fails with a plain IOException, which is not an access denied.
class DenyingFileSystem extends RawLocalFileSystem {
  override def getScheme: String = "denyfs"
  override def getUri: URI = URI.create("denyfs:///")

  override def open(f: Path, bufferSize: Int): FSDataInputStream = {
    val name = f.getName
    if (name.startsWith("denied-open")) {
      throw new AccessDeniedException(f.toString, "getFileStatus", "403 Forbidden")
    } else if (name.startsWith("broken-open")) {
      throw new java.io.IOException("connection reset by peer")
    } else if (name.startsWith("denied-read")) {
      new FSDataInputStream(new FSInputStream {
        override def seek(pos: Long): Unit = {}
        override def getPos: Long = 0L
        override def seekToNewSource(targetPos: Long): Boolean = false
        override def read(): Int = throw new AccessDeniedException(f.toString, "read", "403 Forbidden")
      })
    } else {
      super.open(f, bufferSize)
    }
  }
}

class S3ConnectorTextRelationSuite extends S3ConnectorTestBase with SharedSparkSession {

  private val textSchema = StructType(Seq(StructField("log", StringType, nullable = false)))

  private def write(dir: File, name: String, content: String): String = {
    val file = new File(dir, name)
    Files.write(file.toPath, content.getBytes(StandardCharsets.UTF_8))
    file.getAbsolutePath
  }

  private def writeGzip(dir: File, name: String, content: String): String = {
    val file = new File(dir, name)
    val out = new GZIPOutputStream(new FileOutputStream(file))
    try out.write(content.getBytes(StandardCharsets.UTF_8)) finally out.close()
    file.getAbsolutePath
  }

  private def newRelation(
      paths: Seq[String],
      filesPerTask: Int = 256,
      ignoreMissing: Boolean = false,
      minReadTasks: Int = 1) =
    new S3ConnectorTextRelation(
      spark.sqlContext,
      paths,
      textSchema,
      spark.sessionState.newHadoopConf(),
      filesPerTask,
      ignoreMissing,
      minReadTasks)

  private def viaRelation(paths: Seq[String]): DataFrame =
    S3SparkUtils.ofRows(spark, LogicalRelation(newRelation(paths), isStreaming = false))

  private def viaDataSource(paths: Seq[String]): DataFrame = {
    val relation = DataSource(
      spark,
      paths = paths,
      userSpecifiedSchema = Some(textSchema),
      className = "text",
      options = Map.empty).resolveRelation(checkFilesExist = false)
    S3SparkUtils.ofRows(spark, LogicalRelation(relation, isStreaming = false))
  }

  private def sorted(df: DataFrame): Seq[String] = df.collect().map(_.getString(0)).sorted.toSeq

  test("same rows as the text data source on edge cases") {
    withTestTempDir { dir =>
      val paths = Seq(
        write(dir, "empty", ""),
        write(dir, "one-line-no-newline", "a b c"),
        write(dir, "trailing-newline", "x\ny\n"),
        write(dir, "blank-lines", "\n\nz\n\n"),
        write(dir, "crlf", "p\r\nq\r\n"),
        write(dir, "lone-cr", "m\rn\ro"),
        write(dir, "unicode", "café 中文 🚀\nlast"),
        writeGzip(dir, "compressed.gz", "g1\ng2\n"))

      sorted(viaRelation(paths)) shouldBe sorted(viaDataSource(paths))
      viaRelation(paths).count() shouldBe viaDataSource(paths).count()
    }
  }

  test("empty path list yields no rows") {
    viaRelation(Seq.empty).count() shouldBe 0
  }

  test("keeps duplicated paths as separate reads like the data source") {
    withTestTempDir { dir =>
      val p = write(dir, "dup", "a\nb\n")
      sorted(viaRelation(Seq(p, p))) shouldBe Seq("a", "a", "b", "b")
    }
  }

  test("splits paths into tasks of filesPerTask files") {
    withTestTempDir { dir =>
      val paths = (1 to 10).map(i => write(dir, s"f$i", s"line$i\n"))
      newRelation(paths, filesPerTask = 3).buildScan().getNumPartitions shouldBe 4
      newRelation(paths, filesPerTask = 100).buildScan().getNumPartitions shouldBe 1
      sorted(viaRelation(paths)) shouldBe (1 to 10).map(i => s"line$i").sorted
    }
  }

  test("numReadTasks spreads small batches over 4 tasks per core and leaves big batches unchanged") {
    def tasks(files: Int, perTask: Int, minTasks: Int): Int =
      S3ConnectorTextRelation.numReadTasks(files, perTask, minTasks)
    def defaultTasks(files: Int, cores: Int): Int =
      tasks(files, 256, S3ConnectorTextRelation.defaultMinReadTasks(cores))

    S3ConnectorTextRelation.defaultMinReadTasks(8) shouldBe 32
    S3ConnectorTextRelation.defaultMinReadTasks(40) shouldBe 160
    S3ConnectorTextRelation.defaultMinReadTasks(0) shouldBe 4

    Seq(
      // files, cores (defaultParallelism), expected tasks
      (0, 40, 1), (1, 40, 1), (10, 40, 10), (1000, 40, 160), (3000, 40, 160), (10000, 40, 160),
      (40960, 40, 160), (100000, 40, 391), (3000000, 40, 11719),
      (0, 8, 1), (1, 8, 1), (10, 8, 10), (200, 8, 32), (1000, 8, 32), (3000, 8, 32), (8192, 8, 32),
      (10000, 8, 40), (3000000, 8, 11719)
    ).foreach { case (files, cores, expected) =>
      withClue(s"files=$files cores=$cores: ") { defaultTasks(files, cores) shouldBe expected }
    }

    // override with a larger minimum and a degenerate one
    tasks(1000, 256, 64) shouldBe 64
    tasks(1000, 256, 0) shouldBe 4
    tasks(1000, 0, 1) shouldBe 1000

    // batches of minTasks * filesPerTask files or more are exactly ceil(files / filesPerTask)
    Seq(160, 32, 100).foreach { minTasks =>
      Seq(256, 100, 1).foreach { perTask =>
        val files = minTasks * perTask
        tasks(files, perTask, minTasks) shouldBe math.ceil(files.toDouble / perTask).toInt
        tasks(files * 7 + 3, perTask, minTasks) shouldBe math.ceil((files * 7 + 3).toDouble / perTask).toInt
      }
    }
  }

  test("minReadTasks sets the number of partitions of a small batch") {
    withTestTempDir { dir =>
      val paths = (1 to 10).map(i => write(dir, s"m$i", s"line$i\n"))
      newRelation(paths, filesPerTask = 256, minReadTasks = 4).buildScan().getNumPartitions shouldBe 4
      newRelation(paths, filesPerTask = 256, minReadTasks = 100).buildScan().getNumPartitions shouldBe 10
      newRelation(paths, filesPerTask = 3, minReadTasks = 2).buildScan().getNumPartitions shouldBe 4
      sorted(S3SparkUtils.ofRows(spark,
        LogicalRelation(newRelation(paths, minReadTasks = 4), isStreaming = false))) shouldBe
        (1 to 10).map(i => s"line$i").sorted
    }
  }

  test("a missing file fails the read unless ignoreMissingFiles is set") {
    withTestTempDir { dir =>
      val present = write(dir, "present", "ok\n")
      val missing = new File(dir, "missing").getAbsolutePath

      intercept[Exception] {
        S3SparkUtils.ofRows(spark, LogicalRelation(newRelation(Seq(present, missing)), isStreaming = false)).collect()
      }

      val tolerant = S3SparkUtils.ofRows(spark,
        LogicalRelation(newRelation(Seq(present, missing), ignoreMissing = true), isStreaming = false))
      sorted(tolerant) shouldBe Seq("ok")
    }
  }

  test("does not list paths while the data source does") {
    spark.sparkContext.hadoopConfiguration.set("fs.countfs.impl", classOf[CountingFileSystem].getName)
    withTestTempDir { dir =>
      val paths = (1 to 5).map(i => "countfs://" + write(dir, s"c$i", s"v$i\n"))

      CountingFileSystem.lists.set(0)
      sorted(viaRelation(paths)) shouldBe (1 to 5).map(i => s"v$i")
      CountingFileSystem.lists.get() shouldBe 0

      sorted(viaDataSource(paths)) shouldBe (1 to 5).map(i => s"v$i")
      assert(CountingFileSystem.lists.get() > 0)
    }
  }

  test("supports only a single string column text source without special options") {
    val ok = (fmt: String, schema: StructType, parts: Seq[String], opts: Map[String, String]) =>
      S3ConnectorTextRelation.supports(fmt, schema, parts, opts)

    ok("text", textSchema, Seq.empty, Map("spark.sql.shuffle.partitions" -> "4")) shouldBe true
    ok("TEXT", textSchema, Seq.empty, Map.empty) shouldBe true
    ok("csv", textSchema, Seq.empty, Map.empty) shouldBe false
    ok("text", textSchema, Seq("dt"), Map.empty) shouldBe false
    ok("text", textSchema.add("n", IntegerType), Seq.empty, Map.empty) shouldBe false
    ok("text", StructType(Seq(StructField("n", IntegerType))), Seq.empty, Map.empty) shouldBe false
    ok("text", textSchema, Seq.empty, Map("lineSep" -> ",")) shouldBe false
    ok("text", textSchema, Seq.empty, Map("wholetext" -> "true")) shouldBe false
    ok("text", textSchema, Seq.empty, Map("recursiveFileLookup" -> "true")) shouldBe false
  }

  test("rows are plain strings") {
    withTestTempDir { dir =>
      val p = write(dir, "types", "only\n")
      viaRelation(Seq(p)).collect().toSeq shouldBe Seq(Row("only"))
      viaRelation(Seq(p)).schema shouldBe textSchema
    }
  }

  private val pathSchema = textSchema.add("path", StringType, nullable = false)

  private def viaPathRelation(paths: Seq[String], readConcurrency: Int): DataFrame =
    S3SparkUtils.ofRows(spark, LogicalRelation(
      new S3ConnectorTextRelation(spark.sqlContext, paths, pathSchema, spark.sessionState.newHadoopConf(),
        256, false, 1, readConcurrency), isStreaming = false))

  test("a schema with a second string column asks for the path of the file") {
    S3ConnectorTextRelation.emitsPath(textSchema) shouldBe false
    S3ConnectorTextRelation.emitsPath(pathSchema) shouldBe true
    S3ConnectorTextRelation.supports("text", pathSchema, Seq.empty, Map.empty) shouldBe true
    S3ConnectorTextRelation.supports("text", pathSchema, Seq("dt"), Map.empty) shouldBe false
    S3ConnectorTextRelation.supports("text", pathSchema, Seq.empty, Map("lineSep" -> ",")) shouldBe false
    S3ConnectorTextRelation.supports("text", pathSchema.add("n", StringType), Seq.empty, Map.empty) shouldBe false
    S3ConnectorTextRelation.supports("text", textSchema.add("n", IntegerType), Seq.empty, Map.empty) shouldBe false
  }

  test("only a text source without partition columns and with two string columns asks for the path") {
    S3ConnectorTextRelation.wantsPath("text", pathSchema, Seq.empty) shouldBe true
    S3ConnectorTextRelation.wantsPath("TEXT", pathSchema, Seq.empty) shouldBe true
    S3ConnectorTextRelation.wantsPath("text", textSchema, Seq.empty) shouldBe false
    S3ConnectorTextRelation.wantsPath("text", pathSchema, Seq("path")) shouldBe false
    S3ConnectorTextRelation.wantsPath("text", textSchema.add("n", IntegerType), Seq.empty) shouldBe false
    Seq("csv", "json", "parquet").foreach { fmt =>
      S3ConnectorTextRelation.wantsPath(fmt, pathSchema, Seq.empty) shouldBe false
    }
  }

  test("every line comes with the path of its own file, read one file at a time or several at once") {
    withTestTempDir { dir =>
      val a = write(dir, "a.log", "a1\na2\n")
      val b = writeGzip(dir, "b.log.gz", "b1\nb2\nb3\n")
      val c = write(dir, "c.log", "c1\n")
      val empty = write(dir, "e.log", "")
      val expected = Seq(
        Row("a1", new Path(a).toString), Row("a2", new Path(a).toString),
        Row("b1", new Path(b).toString), Row("b2", new Path(b).toString), Row("b3", new Path(b).toString),
        Row("c1", new Path(c).toString))
      Seq(1, 4).foreach { concurrency =>
        val rows = viaPathRelation(Seq(a, b, empty, c), concurrency)
        rows.schema.fields.map(_.name).toSeq shouldBe Seq("log", "path")
        rows.collect().toSeq.sortBy(r => (r.getString(1), r.getString(0))) shouldBe expected
      }
    }
  }

  test("the path of a line does not carry the size and eTag of the S3 event") {
    withTestTempDir { dir =>
      val a = write(dir, "known.log", "x\n")
      val target = S3ConnectorTextRelation.withKnownInfo(a, 2L, "etag")
      Seq(1, 4).foreach { concurrency =>
        viaPathRelation(Seq(target), concurrency).collect().toSeq shouldBe Seq(Row("x", new Path(a).toString))
      }
    }
  }

  test("a read target carries the size and eTag of the S3 event") {
    val target = S3ConnectorTextRelation.withKnownInfo("s3://bucket/key", 42L, "abc")
    S3ConnectorTextRelation.parseTarget(target) shouldBe (("s3://bucket/key", Some((42L, "abc"))))
    S3ConnectorTextRelation.parseTarget("s3://bucket/key") shouldBe (("s3://bucket/key", None))
    S3ConnectorTextRelation.parseTarget(S3ConnectorTextRelation.withKnownInfo("s3://bucket/key", 42L, "")) shouldBe
      (("s3://bucket/key", Some((42L, ""))))
    S3ConnectorTextRelation.parseTarget("s3://bucket/key\u0001notanumber\u0001abc")._2 shouldBe None
    S3ConnectorTextRelation.parseTarget("s3://bucket/key\u0001-5\u0001abc")._2 shouldBe None
  }

  private def newConcurrentRelation(paths: Seq[String]) =
    new S3ConnectorTextRelation(spark.sqlContext, paths, textSchema, spark.sessionState.newHadoopConf(),
      256, false, 1, 4)

  test("a known size on a file system that cannot skip the HEAD falls back to a normal open") {
    withTestTempDir { dir =>
      val content = "line1\nline2\nline3\n"
      val p = write(dir, "known", content)
      val size = content.getBytes(StandardCharsets.UTF_8).length.toLong
      val target = S3ConnectorTextRelation.withKnownInfo(p, size, "etag")
      sorted(viaRelation(Seq(target))) shouldBe Seq("line1", "line2", "line3")
      sorted(S3SparkUtils.ofRows(spark, LogicalRelation(newConcurrentRelation(Seq(target)), isStreaming = false))) shouldBe
        Seq("line1", "line2", "line3")
    }
  }

  test("an empty file with a known size of 0 gives no lines, and a wrong size on an empty file fails") {
    withTestTempDir { dir =>
      val p = write(dir, "empty", "")
      val ok = S3ConnectorTextRelation.withKnownInfo(p, 0L, "etag")
      viaRelation(Seq(ok)).collect() shouldBe empty
      S3SparkUtils.ofRows(spark, LogicalRelation(newConcurrentRelation(Seq(ok)), isStreaming = false)).collect() shouldBe empty
      val bad = S3ConnectorTextRelation.withKnownInfo(p, 7L, "etag")
      val e = intercept[Exception] {
        S3SparkUtils.ofRows(spark, LogicalRelation(newConcurrentRelation(Seq(bad)), isStreaming = false)).collect()
      }
      e.getMessage should include("S3 event said 7")
    }
  }

  test("a known size that differs from the real size fails instead of returning truncated data") {
    withTestTempDir { dir =>
      val p = write(dir, "wrongsize", "a\nb\n")
      val target = S3ConnectorTextRelation.withKnownInfo(p, 99L, "etag")
      val e = intercept[Exception] {
        S3SparkUtils.ofRows(spark, LogicalRelation(newConcurrentRelation(Seq(target)), isStreaming = false)).collect()
      }
      e.getMessage should include("S3 event said 99")
    }
  }

  private def parkingRelation(
      paths: Seq[String],
      readConcurrency: Int,
      handler: Option[UnreadableFileHandler]): S3ConnectorTextRelation = {
    spark.sparkContext.hadoopConfiguration.set("fs.denyfs.impl", classOf[DenyingFileSystem].getName)
    new S3ConnectorTextRelation(spark.sqlContext, paths, textSchema, spark.sessionState.newHadoopConf(),
      256, false, 1, readConcurrency, S3ConnectorTextRelation.DefaultMaxBufferedFileBytes, handler)
  }

  private def parked(sent: ConcurrentLinkedQueue[(String, String)]): Seq[String] = {
    import org.json4s.DefaultFormats
    import org.json4s.jackson.JsonMethods.parse
    implicit val formats: DefaultFormats.type = DefaultFormats
    sent.asScala.toSeq.map { case (_, body) =>
      (parse(body) \ "Records" \ "s3" \ "object" \ "key").extract[Array[String]].head
    }.sorted
  }

  Seq(1, 4).foreach { readConcurrency =>
    val reader = if (readConcurrency == 1) "sequential" else "concurrent"

    test(s"$reader reader: a file that answers 403 is skipped, parked and counted, the rest of the batch is read") {
      withTestTempDir { dir =>
        val files = Seq(
          "denyfs://" + write(dir, "ok1", "a\nb\n"),
          "denyfs://" + write(dir, "denied-open-1", "never\n"),
          "denyfs://" + write(dir, "ok2", "c\n"),
          "denyfs://" + write(dir, "denied-read-2", "never\n"),
          "denyfs://" + write(dir, "ok3", "d\n"))
        val sent = new ConcurrentLinkedQueue[(String, String)]()
        UnreadableFileHandler.senderFactory = _ => new ParkingSender {
          override def send(queueUrl: String, body: String): Unit = sent.add((queueUrl, body))
        }
        UnreadableFileHandler.resetSenders()
        val counter = spark.sparkContext.longAccumulator("test-parked")
        val buckets = new UnreadableBucketsAccumulator()
        spark.sparkContext.register(buckets, "test-parked-buckets")
        val handler = new UnreadableFileHandler(ParkingSpec("https://sqs.test/parked", "us-east-1"), counter, Some(buckets))

        val rows = S3SparkUtils.ofRows(spark, LogicalRelation(
          parkingRelation(files, readConcurrency, Some(handler)), isStreaming = false))

        sorted(rows) shouldBe Seq("a", "b", "c", "d")
        counter.sum shouldBe 2L
        // the tasks count the files for their bucket and the driver merges the copies
        buckets.value.values.sum shouldBe 2L
        sent.asScala.map(_._1).toSet shouldBe Set("https://sqs.test/parked")
        parked(sent).map(_.split("/").last) shouldBe Seq("denied-open-1", "denied-read-2")
      }
    }

    test(s"$reader reader: with the skip action the file is skipped and counted, and nothing is sent") {
      withTestTempDir { dir =>
        val files = Seq(
          "denyfs://" + write(dir, "ok1", "a\nb\n"),
          "denyfs://" + write(dir, "denied-open-1", "never\n"),
          "denyfs://" + write(dir, "ok2", "c\n"),
          "denyfs://" + write(dir, "denied-read-2", "never\n"))
        val sent = new ConcurrentLinkedQueue[(String, String)]()
        UnreadableFileHandler.senderFactory = _ => new ParkingSender {
          override def send(queueUrl: String, body: String): Unit = sent.add((queueUrl, body))
        }
        UnreadableFileHandler.resetSenders()
        val counter = spark.sparkContext.longAccumulator("test-skipped")
        val handler = new UnreadableFileHandler(None, counter)

        sorted(S3SparkUtils.ofRows(spark, LogicalRelation(
          parkingRelation(files, readConcurrency, Some(handler)), isStreaming = false))) shouldBe Seq("a", "b", "c")
        counter.sum shouldBe 2L
        sent.size() shouldBe 0
      }
    }

    test(s"$reader reader: a file that cannot be parked fails the batch instead of being lost") {
      withTestTempDir { dir =>
        val files = Seq(
          "denyfs://" + write(dir, "ok1", "a\n"),
          "denyfs://" + write(dir, "denied-open-1", "never\n"))
        UnreadableFileHandler.senderFactory = _ => new ParkingSender {
          override def send(queueUrl: String, body: String): Unit =
            throw new S3ConnectorException("parking queue is down")
        }
        UnreadableFileHandler.resetSenders()
        val counter = spark.sparkContext.longAccumulator("test-parked-fail")
        val handler = new UnreadableFileHandler(ParkingSpec("https://sqs.test/parked", "us-east-1"), counter)

        val e = intercept[Exception] {
          S3SparkUtils.ofRows(spark, LogicalRelation(
            parkingRelation(files, readConcurrency, Some(handler)), isStreaming = false)).collect()
        }
        e.getMessage should include("parking queue is down")
        counter.sum shouldBe 0L
      }
    }

    test(s"$reader reader: without a parking queue a 403 still fails the batch (off by default)") {
      withTestTempDir { dir =>
        val files = Seq(
          "denyfs://" + write(dir, "ok1", "a\n"),
          "denyfs://" + write(dir, "denied-open-1", "never\n"))
        val e = intercept[Exception] {
          S3SparkUtils.ofRows(spark, LogicalRelation(
            parkingRelation(files, readConcurrency, None), isStreaming = false)).collect()
        }
        e.getMessage should include("403 Forbidden")
      }
    }

    test(s"$reader reader: an error that is not a 403 is not parked and fails the batch") {
      withTestTempDir { dir =>
        val files = Seq(
          "denyfs://" + write(dir, "ok1", "a\n"),
          "denyfs://" + write(dir, "broken-open-1", "never\n"))
        val sent = new ConcurrentLinkedQueue[(String, String)]()
        UnreadableFileHandler.senderFactory = _ => new ParkingSender {
          override def send(queueUrl: String, body: String): Unit = sent.add((queueUrl, body))
        }
        UnreadableFileHandler.resetSenders()
        val counter = spark.sparkContext.longAccumulator("test-parked-other")
        val handler = new UnreadableFileHandler(ParkingSpec("https://sqs.test/parked", "us-east-1"), counter)

        val e = intercept[Exception] {
          S3SparkUtils.ofRows(spark, LogicalRelation(
            parkingRelation(files, readConcurrency, Some(handler)), isStreaming = false)).collect()
        }
        e.getMessage should include("connection reset by peer")
        sent.size() shouldBe 0
        counter.sum shouldBe 0L
      }
    }
  }

  test("a compressed file that answers 403 at its first read is parked too, not only an uncompressed one") {
    withTestTempDir { dir =>
      val files = Seq(
        "denyfs://" + writeGzip(dir, "ok1.gz", "a\nb\n"),
        // the codec reads the gzip header when the stream is created: that is where the 403 shows up
        "denyfs://" + write(dir, "denied-read-compressed.gz", "never\n"))
      val sent = new ConcurrentLinkedQueue[(String, String)]()
      UnreadableFileHandler.senderFactory = _ => new ParkingSender {
        override def send(queueUrl: String, body: String): Unit = sent.add((queueUrl, body))
      }
      UnreadableFileHandler.resetSenders()
      val counter = spark.sparkContext.longAccumulator("test-parked-gz")
      val handler = new UnreadableFileHandler(ParkingSpec("https://sqs.test/parked", "us-east-1"), counter)

      Seq(1, 4).foreach { readConcurrency =>
        counter.reset()
        sent.clear()
        sorted(S3SparkUtils.ofRows(spark, LogicalRelation(
          parkingRelation(files, readConcurrency, Some(handler)), isStreaming = false))) shouldBe Seq("a", "b")
        counter.sum shouldBe 1L
        parked(sent).map(_.split("/").last) shouldBe Seq("denied-read-compressed.gz")
      }
    }
  }

  test("a parked file keeps the size and eTag of the S3 event in its notification") {
    withTestTempDir { dir =>
      val denied = "denyfs://" + write(dir, "denied-open-1", "never\n")
      val target = S3ConnectorTextRelation.withKnownInfo(denied, 6L, "tag-1")
      val sent = new ConcurrentLinkedQueue[(String, String)]()
      UnreadableFileHandler.senderFactory = _ => new ParkingSender {
        override def send(queueUrl: String, body: String): Unit = sent.add((queueUrl, body))
      }
      UnreadableFileHandler.resetSenders()
      val handler = new UnreadableFileHandler(
        ParkingSpec("https://sqs.test/parked", "us-east-1"), spark.sparkContext.longAccumulator("test-parked-info"))

      S3SparkUtils.ofRows(spark, LogicalRelation(
        parkingRelation(Seq(target), 4, Some(handler)), isStreaming = false)).collect() shouldBe empty
      sent.size() shouldBe 1
      sent.peek()._2 should include("\"size\":6")
      sent.peek()._2 should include("\"eTag\":\"tag-1\"")
    }
  }
}
