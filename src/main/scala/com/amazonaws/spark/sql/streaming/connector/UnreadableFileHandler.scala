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

import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.TimeUnit

import scala.annotation.tailrec
import org.json4s.JsonDSL._
import org.json4s.jackson.JsonMethods.{compact, render}
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration
import software.amazon.awssdk.core.retry.RetryPolicy
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.sqs.SqsAsyncClient
import software.amazon.awssdk.services.sqs.model.SendMessageRequest

import org.apache.spark.internal.Logging
import org.apache.spark.util.LongAccumulator

/**
 * Where the notification of a log file that the job cannot read (403 / AccessDenied) is sent. Serializable: it is
 * shipped to the executors, which build the SQS client lazily and share it per JVM.
 */
final case class ParkingSpec(queueUrl: String, region: String) extends Serializable

/** Sends one message to the parking queue. Throws when the message could not be sent. */
trait ParkingSender {
  def send(queueUrl: String, body: String): Unit
}

/** Sends with the SQS async client and waits for the answer, so a failed send fails the task. */
final class SqsParkingSender(client: SqsAsyncClient, sendTimeoutSeconds: Long = 60L) extends ParkingSender {
  override def send(queueUrl: String, body: String): Unit = {
    val request = SendMessageRequest.builder().queueUrl(queueUrl).messageBody(body).build()
    try {
      client.sendMessage(request).get(sendTimeoutSeconds, TimeUnit.SECONDS)
    } catch {
      case e: Exception =>
        val failure = new S3ConnectorException(s"Could not send the notification to the parking queue $queueUrl: $e")
        failure.initCause(e)
        throw failure
    }
  }
}

/** What the connector does with a file that answers 403 / AccessDenied (spark.s3conn.unreadableFileAction). */
sealed abstract class UnreadableFileAction(val name: String)

object UnreadableFileAction {
  /** The batch fails (the default). */
  case object Fail extends UnreadableFileAction("fail")
  /** The file is skipped and its notification goes to the parking queue. */
  case object Park extends UnreadableFileAction("park")
  /** The file is skipped, nothing is kept. */
  case object Skip extends UnreadableFileAction("skip")
}

/**
 * Handles an unreadable file: the batch goes on without it. With a parking queue its notification waits there until
 * the permission exists, and then SQS redrive moves it back to the main queue; if the notification cannot be parked
 * the exception reaches Spark and the batch fails loudly. Without a parking queue (action skip) the file is only
 * logged and counted. The count is kept for each source bucket too (`buckets`), for the progress of the query.
 */
final class UnreadableFileHandler(
    parking: Option[ParkingSpec],
    counter: LongAccumulator,
    buckets: Option[UnreadableBucketsAccumulator] = None)
  extends Serializable with Logging {

  def this(spec: ParkingSpec, counter: LongAccumulator) = this(Some(spec), counter, None)

  def this(spec: ParkingSpec, counter: LongAccumulator, buckets: Option[UnreadableBucketsAccumulator]) =
    this(Some(spec), counter, buckets)

  /** Called by the readers when the file could not be opened or read (nothing of it has been returned yet). */
  def handle(path: String, known: Option[(Long, String)], cause: Throwable): Unit = {
    val (bucket, key) = UnreadableFileHandler.splitPath(path)
    val what = parking match {
      case Some(spec) => s"skipping the file and parking its notification in ${spec.queueUrl}"
      case None => "skipping the file, its notification is not kept (unreadableFileAction=skip)"
    }
    logWarning(s"s3conn cannot read s3://$bucket/$key (${cause.getClass.getSimpleName}: ${cause.getMessage}): $what")
    parking.foreach { spec =>
      val body = UnreadableFileHandler.parkedMessageBody(bucket, key, known, System.currentTimeMillis())
      UnreadableFileHandler.sender(spec).send(spec.queueUrl, body)
    }
    counter.add(1L)
    buckets.foreach(_.add(bucket))
  }
}

object UnreadableFileHandler extends Logging {

  // The format of the S3 events, always with the milliseconds: the connector parses it with this exact pattern.
  private val TimeFormat = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC)

  /**
   * Resolves spark.s3conn.unreadableFileAction with spark.s3conn.parkingQueueUrl. Nothing set is fail; a parking queue
   * without an action is park (the option of the first test images); an explicit fail keeps the queue unused. A
   * conflicting or incomplete combination fails at startup: park needs the queue, and skip must not silently take
   * the place of a parking queue that is configured.
   */
  def resolveAction(action: Option[String], parkingQueueUrl: Option[String]): UnreadableFileAction = {
    import com.amazonaws.spark.sql.streaming.connector.S3ConnectorSourceOptions.{PARKING_QUEUE_URL, UNREADABLE_FILE_ACTION}
    val url = parkingQueueUrl.map(_.trim).filter(_.nonEmpty)
    action.map(_.trim).filter(_.nonEmpty) match {
      case None => if (url.isDefined) UnreadableFileAction.Park else UnreadableFileAction.Fail
      case Some(v) => v.toLowerCase(java.util.Locale.ROOT) match {
        case "fail" =>
          if (url.isDefined) {
            logWarning(s"$UNREADABLE_FILE_ACTION=fail: the parking queue of $PARKING_QUEUE_URL is not used")
          }
          UnreadableFileAction.Fail
        case "park" =>
          if (url.isEmpty) {
            throw new IllegalArgumentException(s"$UNREADABLE_FILE_ACTION=park needs $PARKING_QUEUE_URL")
          }
          UnreadableFileAction.Park
        case "skip" =>
          if (url.isDefined) {
            throw new IllegalArgumentException(
              s"$UNREADABLE_FILE_ACTION=skip conflicts with $PARKING_QUEUE_URL: remove the queue, or use park")
          }
          UnreadableFileAction.Skip
        case _ =>
          throw new IllegalArgumentException(
            s"Invalid value '$v' for $UNREADABLE_FILE_ACTION, must be one of fail, park, skip")
      }
    }
  }

  /** Name of the marker field that the parser looks for in a parked notification. */
  val MarkerField = "s3conn"

  // Replaced in tests; executors of a local test run share the JVM of the test.
  @volatile private[connector] var senderFactory: ParkingSpec => ParkingSender = spec => {
    val client = SqsAsyncClient.builder
      .region(Region.of(spec.region))
      .overrideConfiguration(ClientOverrideConfiguration.builder.retryPolicy(RetryPolicy.builder.numRetries(10).build).build)
      .credentialsProvider(ConnectorAwsCredentialsProvider.builder.build().provider)
      .build
    sys.addShutdownHook(try client.close() catch { case _: Throwable => })
    new SqsParkingSender(client)
  }

  private val senders = new java.util.concurrent.ConcurrentHashMap[ParkingSpec, ParkingSender]()

  private[connector] def sender(spec: ParkingSpec): ParkingSender = {
    val existing = senders.get(spec)
    if (existing != null) existing else senders.computeIfAbsent(spec, new java.util.function.Function[ParkingSpec, ParkingSender] {
      override def apply(s: ParkingSpec): ParkingSender = senderFactory(s)
    })
  }

  private[connector] def resetSenders(): Unit = senders.clear()

  /** s3://bucket/key (the scheme can be s3, s3a or s3n) to (bucket, key), without decoding anything. */
  private[connector] def splitPath(path: String): (String, String) = {
    val schemeEnd = path.indexOf("://")
    val rest = if (schemeEnd >= 0) path.substring(schemeEnd + 3) else path
    val slash = rest.indexOf('/')
    if (slash < 0) (rest, "") else (rest.substring(0, slash), rest.substring(slash + 1))
  }

  // Same encoding as an S3 event: the key is URL encoded, "/" stays. The parser decodes it with URLDecoder.
  private def encodeKey(key: String): String =
    key.split("/", -1).map(URLEncoder.encode(_, StandardCharsets.UTF_8.name())).mkString("/")

  /**
   * A minimal S3 event notification for the file, the shape that the connector parses, plus the marker field that
   * tells the connector to read the file again even if it already planned it in a batch (see AsyncSqsClientImpl).
   * The original notification is not available on the executors (and not at all in a batch replayed after a
   * restart), so the body is rebuilt from the bucket, the key and, when known, the size and eTag of the event.
   */
  private[connector] def parkedMessageBody(
      bucket: String, key: String, known: Option[(Long, String)], nowMs: Long): String = {
    val now = TimeFormat.format(Instant.ofEpochMilli(nowMs))
    val objectJson: org.json4s.JObject = known match {
      case Some((size, eTag)) if eTag.nonEmpty =>
        ("key" -> encodeKey(key)) ~ ("size" -> size) ~ ("eTag" -> eTag)
      case Some((size, _)) =>
        ("key" -> encodeKey(key)) ~ ("size" -> size)
      case None =>
        ("key" -> encodeKey(key))
    }
    val json =
      ("Records" -> List(
        ("eventVersion" -> "2.1") ~
        ("eventSource" -> "aws:s3") ~
        ("eventTime" -> now) ~
        ("eventName" -> "ObjectCreated:Put") ~
        ("s3" -> (("bucket" -> ("name" -> bucket)) ~ ("object" -> objectJson))))) ~
      (MarkerField -> (("parked" -> true) ~ ("parkedAt" -> now)))
    compact(render(json))
  }

  /**
   * True when the exception (or one of its causes) is an access denied answer of S3: S3A turns the 403 and the
   * AccessDenied error code into a java.nio.file.AccessDeniedException; the AWS exception is matched by its status
   * code in the message as a second line of defence.
   */
  def isAccessDenied(t: Throwable): Boolean = {
    @tailrec def loop(e: Throwable, depth: Int): Boolean = {
      if (e == null || depth > 10) {
        false
      } else if (e.isInstanceOf[java.nio.file.AccessDeniedException]) {
        true
      } else if (e.getClass.getName == "com.amazonaws.services.s3.model.AmazonS3Exception" && hasStatus403(e)) {
        true
      } else {
        loop(e.getCause, depth + 1)
      }
    }
    loop(t, 0)
  }

  private def hasStatus403(e: Throwable): Boolean =
    try {
      e.getClass.getMethod("getStatusCode").invoke(e) == Integer.valueOf(403)
    } catch {
      case _: Throwable => false
    }
}
