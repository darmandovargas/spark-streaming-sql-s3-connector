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

import java.io.{FileNotFoundException, IOException, UncheckedIOException}
import java.net.URLDecoder
import java.nio.file.AccessDeniedException
import java.util.concurrent.{CompletableFuture, ExecutionException}

import org.json4s.DefaultFormats
import org.json4s.jackson.JsonMethods.parse
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, verify, when}
import org.scalatest.matchers.should.Matchers.convertToAnyShouldWrapper
import software.amazon.awssdk.services.sqs.SqsAsyncClient
import software.amazon.awssdk.services.sqs.model.{SendMessageRequest, SendMessageResponse}

import org.apache.spark.util.LongAccumulator

class UnreadableFileHandlerSuite extends S3ConnectorTestBase {

  implicit val formats: DefaultFormats.type = DefaultFormats

  private def recordingSender(sent: java.util.List[(String, String)]): ParkingSender = new ParkingSender {
    override def send(queueUrl: String, body: String): Unit = sent.add((queueUrl, body))
  }

  after {
    UnreadableFileHandler.resetSenders()
  }

  test("splitPath splits the bucket and the key of a path without decoding it") {
    UnreadableFileHandler.splitPath("s3://bucket/a/b c/d+e%41.gz") shouldBe (("bucket", "a/b c/d+e%41.gz"))
    UnreadableFileHandler.splitPath("s3a://bucket/key") shouldBe (("bucket", "key"))
    UnreadableFileHandler.splitPath("s3://bucket") shouldBe (("bucket", ""))
  }

  test("the parked message is a notification that the connector parses, with the key encoded like S3 does") {
    val keys = Seq(
      "pointfive-a7120b37/2026-11-20-04-14-56-C0C8974DD141E68A",
      "dir with space/file+plus%percent&amp=eq.gz",
      "café/中文/🚀.txt",
      "trailing/")
    keys.foreach { key =>
      val body = UnreadableFileHandler.parkedMessageBody("my-bucket", key, Some((123L, "etag1")), 1700000000000L)
      val json = parse(body)
      (json \ "Records" \ "eventName").extract[Array[String]].head shouldBe "ObjectCreated:Put"
      (json \ "Records" \ "eventTime").extract[Array[String]].head shouldBe "2023-11-14T22:13:20.000Z"
      (json \ "Records" \ "s3" \ "bucket" \ "name").extract[Array[String]].head shouldBe "my-bucket"
      (json \ "Records" \ "s3" \ "object" \ "size").extract[Array[Long]].head shouldBe 123L
      (json \ "Records" \ "s3" \ "object" \ "eTag").extract[Array[String]].head shouldBe "etag1"
      (json \ UnreadableFileHandler.MarkerField \ "parked").extract[Boolean] shouldBe true
      // the parser of the connector builds s3://bucket/key and URL decodes the whole string
      val encodedKey = (json \ "Records" \ "s3" \ "object" \ "key").extract[Array[String]].head
      URLDecoder.decode("s3://my-bucket/" + encodedKey, "UTF-8") shouldBe s"s3://my-bucket/$key"
    }
  }

  test("the times of the parked message have the milliseconds, the format that the connector parses") {
    // an Instant prints no fraction when the milliseconds are 0: the connector could not parse that
    Seq(0L, 1000L, 1700000000000L, 1700000000123L).foreach { ms =>
      val json = parse(UnreadableFileHandler.parkedMessageBody("b", "k", None, ms))
      val eventTime = (json \ "Records" \ "eventTime").extract[Array[String]].head
      val parkedAt = (json \ UnreadableFileHandler.MarkerField \ "parkedAt").extract[String]
      eventTime shouldBe parkedAt
      Utils.convertTimestampToMills(eventTime) shouldBe ms
    }
  }

  test("the parked message leaves out the size and the eTag that are not known") {
    val unknown = parse(UnreadableFileHandler.parkedMessageBody("b", "k", None, 0L))
    (unknown \ "Records" \ "s3" \ "object" \ "size").extractOpt[Array[Long]].flatMap(_.headOption) shouldBe None
    (unknown \ "Records" \ "s3" \ "object" \ "eTag").extractOpt[Array[String]].flatMap(_.headOption) shouldBe None

    val noTag = parse(UnreadableFileHandler.parkedMessageBody("b", "k", Some((7L, "")), 0L))
    (noTag \ "Records" \ "s3" \ "object" \ "size").extract[Array[Long]].head shouldBe 7L
    (noTag \ "Records" \ "s3" \ "object" \ "eTag").extractOpt[Array[String]].flatMap(_.headOption) shouldBe None
  }

  test("access denied is recognised by the exception or by one of its causes, other errors are not") {
    val denied = new AccessDeniedException("s3a://b/k", "getFileStatus", "403 Forbidden")
    UnreadableFileHandler.isAccessDenied(denied) shouldBe true
    UnreadableFileHandler.isAccessDenied(new ExecutionException(denied)) shouldBe true
    UnreadableFileHandler.isAccessDenied(new UncheckedIOException(new IOException("wrapped", denied))) shouldBe true
    UnreadableFileHandler.isAccessDenied(new RuntimeException("x", new RuntimeException("y", denied))) shouldBe true

    UnreadableFileHandler.isAccessDenied(new FileNotFoundException("404")) shouldBe false
    UnreadableFileHandler.isAccessDenied(new IOException("connection reset")) shouldBe false
    UnreadableFileHandler.isAccessDenied(new RuntimeException("AccessDenied is only a word here")) shouldBe false
    UnreadableFileHandler.isAccessDenied(null) shouldBe false

    // a cause that points back to itself must not loop
    val loop = new RuntimeException("loop")
    loop.initCause(new RuntimeException("inner", loop))
    UnreadableFileHandler.isAccessDenied(loop) shouldBe false
  }

  test("park sends the notification of the file to the parking queue and counts it") {
    val sent = new java.util.concurrent.CopyOnWriteArrayList[(String, String)]()
    UnreadableFileHandler.senderFactory = _ => recordingSender(sent)
    val counter = new LongAccumulator
    val handler = new UnreadableFileHandler(ParkingSpec("https://sqs.test/parked", "us-east-1"), counter)

    handler.handle("s3://bucket/dir/file.gz", Some((10L, "tag")), new AccessDeniedException("403"))

    sent.size() shouldBe 1
    sent.get(0)._1 shouldBe "https://sqs.test/parked"
    val json = parse(sent.get(0)._2)
    (json \ "Records" \ "s3" \ "bucket" \ "name").extract[Array[String]].head shouldBe "bucket"
    (json \ "Records" \ "s3" \ "object" \ "key").extract[Array[String]].head shouldBe "dir/file.gz"
    counter.sum shouldBe 1L
  }

  test("park and skip count the unreadable files for each source bucket, and a handler without the accumulator still works") {
    val sent = new java.util.concurrent.CopyOnWriteArrayList[(String, String)]()
    UnreadableFileHandler.senderFactory = _ => recordingSender(sent)

    val parkedBuckets = new UnreadableBucketsAccumulator()
    val parking = new UnreadableFileHandler(
      ParkingSpec("https://sqs.test/parked", "us-east-1"), new LongAccumulator, Some(parkedBuckets))
    parking.handle("s3://bucket-a/dir/f1", None, new AccessDeniedException("403"))
    parking.handle("s3a://bucket-a/dir/f2", Some((1L, "t")), new AccessDeniedException("403"))
    parking.handle("s3://bucket-b/f3", None, new AccessDeniedException("403"))
    parkedBuckets.value shouldBe Map("bucket-a" -> 2L, "bucket-b" -> 1L)
    sent.size() shouldBe 3

    val skippedBuckets = new UnreadableBucketsAccumulator()
    val skipping = new UnreadableFileHandler(None, new LongAccumulator, Some(skippedBuckets))
    skipping.handle("s3://bucket-c/x", None, new AccessDeniedException("403"))
    skippedBuckets.value shouldBe Map("bucket-c" -> 1L)
    sent.size() shouldBe 3

    // no accumulator (the tests of the readers and older callers): the total counter is all there is
    val counter = new LongAccumulator
    new UnreadableFileHandler(None, counter).handle("s3://bucket-d/x", None, new AccessDeniedException("403"))
    counter.sum shouldBe 1L
  }

  test("a notification that cannot be parked is not counted for its bucket, the exception reaches the task") {
    UnreadableFileHandler.senderFactory = _ => new ParkingSender {
      override def send(queueUrl: String, body: String): Unit = throw new S3ConnectorException("queue down")
    }
    val counter = new LongAccumulator
    val buckets = new UnreadableBucketsAccumulator()
    val handler = new UnreadableFileHandler(ParkingSpec("https://sqs.test/parked", "us-east-1"), counter, Some(buckets))
    intercept[S3ConnectorException] {
      handler.handle("s3://bucket-a/x", None, new AccessDeniedException("403"))
    }
    counter.sum shouldBe 0L
    buckets.isZero shouldBe true
  }

  test("skip logs and counts the file and sends nothing anywhere") {
    val sent = new java.util.concurrent.CopyOnWriteArrayList[(String, String)]()
    UnreadableFileHandler.senderFactory = _ => recordingSender(sent)
    val counter = new LongAccumulator
    val handler = new UnreadableFileHandler(None, counter)

    handler.handle("s3://bucket/dir/file.gz", Some((10L, "tag")), new AccessDeniedException("403"))
    handler.handle("s3://bucket/other", None, new AccessDeniedException("403"))

    sent.size() shouldBe 0
    counter.sum shouldBe 2L
  }

  test("the action is fail without options, park with a parking queue, and the explicit values are checked") {
    import UnreadableFileAction.{Fail, Park, Skip}
    val url = Some("https://sqs.us-east-1.amazonaws.com/123456789012/q-parked")

    // nothing, or only a blank value: the batch fails, as before
    UnreadableFileHandler.resolveAction(None, None) shouldBe Fail
    UnreadableFileHandler.resolveAction(Some(""), Some("  ")) shouldBe Fail
    // a parking queue and no action keeps the behaviour of the first test images
    UnreadableFileHandler.resolveAction(None, url) shouldBe Park
    UnreadableFileHandler.resolveAction(Some("  "), url) shouldBe Park
    // explicit values, any case
    UnreadableFileHandler.resolveAction(Some("fail"), None) shouldBe Fail
    UnreadableFileHandler.resolveAction(Some("FAIL"), url) shouldBe Fail
    UnreadableFileHandler.resolveAction(Some("park"), url) shouldBe Park
    UnreadableFileHandler.resolveAction(Some(" Park "), url) shouldBe Park
    UnreadableFileHandler.resolveAction(Some("skip"), None) shouldBe Skip
    UnreadableFileHandler.resolveAction(Some("Skip"), Some("")) shouldBe Skip
  }

  test("an invalid action, park without a queue and skip with a queue fail at startup with a clear message") {
    val url = Some("https://sqs.us-east-1.amazonaws.com/123456789012/q-parked")

    val invalid = intercept[IllegalArgumentException] { UnreadableFileHandler.resolveAction(Some("ignore"), None) }
    invalid.getMessage should include("spark.s3conn.unreadableFileAction")
    invalid.getMessage should include("'ignore'")
    invalid.getMessage should include("fail, park, skip")

    val parkWithoutQueue = intercept[IllegalArgumentException] {
      UnreadableFileHandler.resolveAction(Some("park"), None)
    }
    parkWithoutQueue.getMessage should include("park needs spark.s3conn.parkingQueueUrl")
    intercept[IllegalArgumentException] { UnreadableFileHandler.resolveAction(Some("park"), Some(" ")) }

    val skipWithQueue = intercept[IllegalArgumentException] { UnreadableFileHandler.resolveAction(Some("skip"), url) }
    skipWithQueue.getMessage should include("skip conflicts with spark.s3conn.parkingQueueUrl")
  }

  test("park does not count the file and fails when the notification cannot be sent") {
    UnreadableFileHandler.senderFactory = _ => new ParkingSender {
      override def send(queueUrl: String, body: String): Unit = throw new S3ConnectorException("queue down")
    }
    val counter = new LongAccumulator
    val handler = new UnreadableFileHandler(ParkingSpec("https://sqs.test/parked", "us-east-1"), counter)

    val e = intercept[S3ConnectorException] {
      handler.handle("s3://bucket/file", None, new AccessDeniedException("403"))
    }
    e.getMessage should include("queue down")
    counter.sum shouldBe 0L
  }

  test("the SQS sender sends the body to the queue and fails when SQS fails") {
    val client = mock(classOf[SqsAsyncClient])
    when(client.sendMessage(any[SendMessageRequest]()))
      .thenReturn(CompletableFuture.completedFuture(SendMessageResponse.builder().messageId("m1").build()))
    new SqsParkingSender(client).send("https://sqs.test/parked", """{"a":1}""")
    val request = org.mockito.ArgumentCaptor.forClass(classOf[SendMessageRequest])
    verify(client).sendMessage(request.capture())
    request.getValue.queueUrl() shouldBe "https://sqs.test/parked"
    request.getValue.messageBody() shouldBe """{"a":1}"""

    val failing = mock(classOf[SqsAsyncClient])
    val failed = new CompletableFuture[SendMessageResponse]()
    failed.completeExceptionally(new RuntimeException("AccessDenied: no sqs:SendMessage"))
    when(failing.sendMessage(any[SendMessageRequest]())).thenReturn(failed)
    val e = intercept[S3ConnectorException] {
      new SqsParkingSender(failing).send("https://sqs.test/parked", "x")
    }
    e.getMessage should include("https://sqs.test/parked")
    e.getCause should not be null
  }
}
