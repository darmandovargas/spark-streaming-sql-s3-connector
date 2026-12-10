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

import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

import com.amazonaws.spark.sql.streaming.connector.S3ConnectorSource.REPROCESS_LOCK_FILE
import com.amazonaws.spark.sql.streaming.connector.S3ConnectorSourceOptions.{FILES_PER_TASK, MAX_BUFFERED_FILE_BYTES, EXCLUDE_PATH_PREFIXES, LOG_EXCLUDED_COUNTS, MIN_READ_TASKS, PARKING_QUEUE_URL, READ_CONCURRENCY, READ_WITHOUT_LISTING, SKIP_HEAD_WITH_EVENT_SIZE, SQS_QUEUE, UNREADABLE_FILE_ACTION}
import com.amazonaws.spark.sql.streaming.connector.Utils.reportTimeTaken
import com.amazonaws.spark.sql.streaming.connector.client.{AsyncQueueClient, AsyncSqsClientBuilder}
import com.amazonaws.spark.sql.streaming.connector.metadataLog.{RocksDBS3SourceLog, S3MetadataLog}
import org.apache.hadoop.fs.{FSDataOutputStream, GlobPattern, Path}

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.connector.read.streaming.ReportsSourceMetrics
import org.apache.spark.sql.execution.datasources.{DataSource, LogicalRelation}
import org.apache.spark.sql.execution.streaming._
import com.amazonaws.spark.sql.streaming.connector.SparkCompat.{FileEntry, FileStreamSourceOffset}
import org.apache.spark.sql.sources.BaseRelation
import org.apache.spark.sql.streaming.connector.s3.S3SparkUtils
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.LongAccumulator

class S3ConnectorSource[T](sparkSession: SparkSession,
                        metadataPath: String,
                        options: Map[String, String],
                        userSchema: Option[StructType])
  extends Source with ReportsSourceMetrics with Logging {

  private val sourceOptions = S3ConnectorSourceOptions(options)

  override def schema: StructType = userSchema.getOrElse(
    throw new S3ConnectorNoSchemaException
  )

  private val fileCache = new S3ConnectorFileCache[T](sourceOptions.maxFileAgeMs)

  private val metadataLog: S3MetadataLog = sourceOptions.queueType match {
    case SQS_QUEUE => new RocksDBS3SourceLog()
    case _ => throw new S3ConnectorUnsupportedQueueTypeException(
      s"Unsupported queue type: ${sourceOptions.queueType}")
  }

  metadataLog.init(sparkSession, metadataPath, fileCache)

  private var metadataLogCurrentOffset = metadataLog.getLatest().map(_._1).getOrElse(-1L)

  private val partitionColumns: Seq[String] = sourceOptions.partitionColumns match {
    case Some(columns) => columns.split(",").map(_.trim)
    case None => Seq.empty
  }

  private def confValue(key: String): Option[String] =
    options.get(key).orElse(sparkSession.sparkContext.getConf.getOption(key))

  // Buckets and prefixes that another service already logs: their notifications are dropped and the files not read.
  private val exclusions: PathExclusions = PathExclusions.parse(confValue(EXCLUDE_PATH_PREFIXES))
  private val exclusionCounters = new ExclusionCounters(exclusions)
  // The lines with the counts of the exclusions can be switched off if they take too much space.
  private val logExcludedCounts: Boolean = ExclusionCounters.parseLogCounts(confValue(LOG_EXCLUDED_COUNTS))
  if (!exclusions.isEmpty) logInfo(s"Files of these buckets and prefixes are not read: $exclusions")

  private val fileValidator = new S3ConnectorFileValidator(sourceOptions, fileCache, metadataLog, exclusions)

  private val readWithoutListing: Boolean =
    confValue(READ_WITHOUT_LISTING).forall(_.toBoolean) &&
      S3ConnectorTextRelation.supports(sourceOptions.fileFormat, userSchema.getOrElse(StructType(Nil)),
        partitionColumns, options)

  // Size and eTag of every file of a batch, taken from the S3 event, kept only in memory (never persisted) until the
  // batch is committed. getBatch gives them to S3A so it does not need a HEAD request per file. A batch that is
  // replayed after a restart has no entry and reads as before (HEAD + GET).
  private val skipHeadWithEventSize: Boolean = readWithoutListing &&
    confValue(SKIP_HEAD_WITH_EVENT_SIZE).exists(_.toBoolean)
  private val knownFileInfo = new java.util.concurrent.ConcurrentHashMap[Long, java.util.HashMap[String, (Long, String)]]()

  private val filesPerTask: Int = confValue(FILES_PER_TASK).map(_.toInt).getOrElse(256)

  private val minReadTasks: Int = math.max(1,
    confValue(MIN_READ_TASKS).map(_.toInt).getOrElse(
      S3ConnectorTextRelation.defaultMinReadTasks(sparkSession.sparkContext.defaultParallelism)))

  private val readConcurrency: Int = math.max(1,
    confValue(READ_CONCURRENCY).map(_.toInt).getOrElse(S3ConnectorTextRelation.DefaultReadConcurrency))

  private val maxBufferedFileBytes: Long = math.max(1L,
    confValue(MAX_BUFFERED_FILE_BYTES).map(_.toLong).getOrElse(S3ConnectorTextRelation.DefaultMaxBufferedFileBytes))

  logInfo(s"getBatch reads files ${if (readWithoutListing) "without" else "with"} listing, " +
    s"readConcurrency=$readConcurrency maxBufferedFileBytes=$maxBufferedFileBytes")

  // What to do with a file that cannot be read (403 / AccessDenied): fail (the default: the batch fails), park (skip
  // it and send its notification to the parking queue) or skip (skip it, nothing is kept). The notification of a
  // parked file is sent to the queue from the executor that found it, before the task goes on, so a failed send fails
  // the batch instead of losing the file. The option is validated here, at startup.
  private val parkingQueueUrl: Option[String] = confValue(PARKING_QUEUE_URL).map(_.trim).filter(_.nonEmpty)
  private val unreadableFileAction: UnreadableFileAction =
    UnreadableFileHandler.resolveAction(confValue(UNREADABLE_FILE_ACTION), parkingQueueUrl)
  // A text source with two string columns asks for the path of the file of each line (see S3ConnectorTextRelation.wantsPath).
  // The text data source of Spark cannot fill the second column, so it is only possible with the read without listing.
  // Other formats, and a text source with a partition column, are not affected.
  require(!S3ConnectorTextRelation.wantsPath(sourceOptions.fileFormat, schema, partitionColumns) || readWithoutListing,
    "A text schema with a path column (two string columns) needs the text format read without listing " +
      "(spark.s3conn.readWithoutListing=true, no special text options)")
  if (unreadableFileAction != UnreadableFileAction.Fail) {
    require(readWithoutListing, s"$UNREADABLE_FILE_ACTION=${unreadableFileAction.name} needs the text format read " +
      "without listing (spark.s3conn.readWithoutListing=true)")
  }
  private val parkedFileCounter: Option[LongAccumulator] = unreadableFileAction match {
    case UnreadableFileAction.Park => Some(sparkSession.sparkContext.longAccumulator("s3conn.parkedUnreadableFiles"))
    case UnreadableFileAction.Skip => Some(sparkSession.sparkContext.longAccumulator("s3conn.skippedUnreadableFiles"))
    case UnreadableFileAction.Fail => None
  }
  // The same files counted for each source bucket, for the progress of the query (metrics() below).
  private val unreadableBuckets: Option[UnreadableBucketsAccumulator] = parkedFileCounter.map { _ =>
    val acc = new UnreadableBucketsAccumulator()
    sparkSession.sparkContext.register(acc, "s3conn.unreadableBuckets")
    acc
  }
  private val unreadableFileHandler: Option[UnreadableFileHandler] = parkedFileCounter.map { counter =>
    new UnreadableFileHandler(
      if (unreadableFileAction == UnreadableFileAction.Park) {
        Some(ParkingSpec(parkingQueueUrl.get, sourceOptions.queueRegion))
      } else {
        None
      },
      counter,
      unreadableBuckets)
  }
  private var parkedFilesLogged = 0L
  logInfo(s"Files that cannot be read (403): action ${unreadableFileAction.name}" +
    parkingQueueUrl.filter(_ => unreadableFileAction == UnreadableFileAction.Park).map(u => s", parked in $u").getOrElse(""))

  private val queueClient: AsyncQueueClient[T] = sourceOptions.queueType match {
    case SQS_QUEUE =>
      var sqsClient: AsyncQueueClient[T] = null

      sqsClient = new AsyncSqsClientBuilder()
      .sourceOptions(sourceOptions)
      .consumer(
        (msg: FileMetadata[T]) => {
          // A notification that comes back from the parking queue is read again even if the file was planned before.
          val validateResult =
            msg.parkedAtMs match {
              case Some(parkedAt) => fileValidator.isValidParkedFile(msg.filePath, parkedAt)
              case None => fileValidator.isValidNewFile(msg.filePath, msg.timestampMs)
            }
          if (validateResult == FileValidResults.Ok) {
            val msgDesc = QueueMessageDesc[T](msg.timestampMs, isProcessed = false, msg.messageId, msg.sizeBytes, msg.eTag)
            val result =
              msg.parkedAtMs match {
                case Some(parkedAt) => fileCache.addParkedFile(msg.filePath, msgDesc, parkedAt)
                case None => fileCache.addIfAbsent(msg.filePath, msgDesc)
              }
            if (result != msgDesc) {
              // isValidNewFile and addIfAbsent are not atomic: a concurrent thread inserted the same
              // path in the window between the two calls. Resolve based on the existing entry state.
              if (result.isProcessed) {
                logDebug(s"SQS message consumer file already processed (concurrent insert): ${msg}")
                msg.messageId.map(sqsClient.deleteInvalidMessageIfNecessary(_))
              } else {
                logDebug(s"SQS message consumer file already in cache (concurrent insert): ${msg}")
                msg.messageId.map(sqsClient.setMessageVisibility(_, sourceOptions.sqsVisibilityTimeoutSeconds))
              }
              false // duplicate — does not count toward maxFilesPerTrigger
            } else {
              logDebug(s"SQS message consumer file added to cache: ${msg}")
              true // new file — counts toward maxFilesPerTrigger
            }
          } else if (validateResult == FileValidResults.ExistInCacheNotProcessed) {
            // SQS redelivered before the file was committed. Retry later.
            logDebug(s"SQS message consumer file already in cache (not processed): ${msg}")
            msg.messageId.map(sqsClient.setMessageVisibility(_, sourceOptions.sqsVisibilityTimeoutSeconds))
            false
          } else {
            logDebug(s"SQS message consumer drop message, reason: ${validateResult}: ${msg}")
            if (validateResult == FileValidResults.PathExcluded) {
              // Dropped on purpose (another service logs it): delete it even if the messages of a consumer error are kept.
              // Counted for the entry that excluded it; the notification itself is only logged at DEBUG above (millions a day).
              exclusions.entryOf(msg.filePath).foreach(exclusionCounters.count)
              msg.messageId.map(sqsClient.deleteMessage(_))
            } else {
              msg.messageId.map(sqsClient.deleteInvalidMessageIfNecessary(_))
            }
            false
          }
        }
      )
      .build()
      sqsClient
    case _ => throw new S3ConnectorUnsupportedQueueTypeException(
      s"Unsupported queue type: ${sourceOptions.queueType}")
  }

  purgeCache()

  logInfo(s"maxFilesPerBatch = ${sourceOptions.maxFilesPerTrigger}, maxFileAgeMs = ${sourceOptions.maxFileAgeMs}")

  for (reprocessStarId <- sourceOptions.reprocessStartBatchId;
       reprocessEndId <- sourceOptions.reprocessEndBatchId
  ) yield handleReprocessing(reprocessStarId, reprocessEndId)

  private def handleReprocessing(startLogId: Int, endLogId: Int): Unit = {
    sourceOptions.reprocessState match {
      case ReprocessStates.DryRun =>
        logInfo(s"Reprocess dry run batch start ${startLogId}, end ${endLogId}." +
          s"Following files to be reprocessed")
        val files = getMetadataLogByRange(startLogId, endLogId)
        files.foreach( file => logInfo(file.productIterator.mkString("\t")))
        throw new S3ConnectorReprocessDryRunException(s"Get ${endLogId -startLogId +1} batches," +
          s" ${files.length} files. Reprocess dry run completed. S3ConnectorReprocessDryRunException to exit.")
      case ReprocessStates.InAction =>
        val fs = new Path(metadataPath).getFileSystem(sparkSession.sparkContext.hadoopConfiguration)
        var os: FSDataOutputStream = null
        try {
          val lockFile = new Path(metadataPath + REPROCESS_LOCK_FILE)
          if (fs.exists(lockFile)) {
            throw new S3ConnectorReprocessLockExistsException(s"${lockFile} already exists." +
              s"Remove it and rerun the reprocessing.")
          }
          os = fs.create(lockFile)

          val files = getMetadataLogByRange(startLogId, endLogId)
          files.foreach { file =>
            fileCache.add(file.path, QueueMessageDesc(file.timestamp, isProcessed = false, None))
          }
        } catch {
          case le: S3ConnectorReprocessLockExistsException => throw le
          case NonFatal(e) =>
            val reprocessException = new S3ConnectorReprocessException("Error in reprocessing")
            reprocessException.addSuppressed(e)
            throw reprocessException
        }
        finally {
          if (os != null) os.close()
        }

      case _ => logWarning("Reprocess skipped")

    }
  }

  /**
   * Returns the data that is between the offsets (`start`, `end`].
   */
  override def getBatch(start: Option[Offset], end: Offset): DataFrame = {
    val startOffset = start.map(FileStreamSourceOffset(_).logOffset).getOrElse(-1L)
    val endOffset = FileStreamSourceOffset(end).logOffset

    assert(startOffset <= endOffset)

    val plannedFiles = getMetadataLogByRange(startOffset + 1, endOffset) // startOffset is exclusive
    // A batch planned before the exclusion existed (or replayed after a restart) can hold files of an excluded prefix.
    val (files, skippedByEntry) = exclusions.split(plannedFiles)(_.path)
    if (skippedByEntry.nonEmpty && logExcludedCounts) {
      logWarning(ExclusionCounters.replayLine(skippedByEntry))
    }

    logInfo(s"getBatch processing ${files.length} files from ${startOffset + 1}:$endOffset")
    logTrace(s"Files are:\n\t" + files.mkString("\n\t"))

    val relation: BaseRelation =
      if (readWithoutListing) {
        val paths = files.map { f =>
          val p = S3ConnectorSource.toReadPath(f.path)
          if (skipHeadWithEventSize) {
            lookupKnownInfo(startOffset + 1, endOffset, f.path)
              .map { case (size, tag) => S3ConnectorTextRelation.withKnownInfo(p, size, tag) }.getOrElse(p)
          } else {
            p
          }
        }
        new S3ConnectorTextRelation(
          sparkSession.sqlContext,
          paths,
          schema,
          sparkSession.sessionState.newHadoopConfWithOptions(options),
          filesPerTask,
          sparkSession.sessionState.conf.ignoreMissingFiles,
          minReadTasks,
          readConcurrency,
          maxBufferedFileBytes,
          unreadableFileHandler)
      } else {
        S3SparkUtils.resolveRelationNoFileCheck(
          DataSource(
            sparkSession,
            paths = files.map(f => S3ConnectorSource.toDataSourcePath(f.path)),
            userSpecifiedSchema = Some(schema),
            partitionColumns = partitionColumns,
            className = sourceOptions.fileFormat,
            options = options))
      }

    S3SparkUtils.ofRows(sparkSession, LogicalRelation(relation, isStreaming = true))
  }

  private def lookupKnownInfo(startId: Long, endId: Long, path: String): Option[(Long, String)] = {
    var id = startId
    var found: Option[(Long, String)] = None
    while (found.isEmpty && id <= endId) {
      val m = knownFileInfo.get(id)
      if (m != null) found = Option(m.get(path))
      id += 1
    }
    found
  }

  /*
  * both startId and endId are inclusive
   */
  private def getMetadataLogByRange(startId: Long, endId: Long) = {
    val globber = sourceOptions.pathGlobFilter.map(new GlobPattern(_))
    metadataLog.get(Some(startId), Some(endId))
      .flatMap(_._2)
      .filter { file => globber.forall(p => p.matches(file.path)) }
  }

  private def fetchMaxOffset(): FileStreamSourceOffset = {

    // only fetch new messages from SQS when not reprocessing
    if (sourceOptions.reprocessState == ReprocessStates.NoReprocess) {
      // If asyncFetch can't finish in time, it continues in a separate thread.
      // And here proceeds with what's available in the fileCache
      queueClient.asyncFetch(sourceOptions.queueFetchWaitTimeoutSeconds)
    }


    val batchFiles = fileCache.getUnprocessedFiles(sourceOptions.maxFilesPerTrigger)

    if (batchFiles.nonEmpty) {
      metadataLogCurrentOffset += 1
      val addSuccess = metadataLog.add(metadataLogCurrentOffset, batchFiles.map {
        case FileMetadata(path, timestamp, _, _, _, _) =>
          FileEntry(path = path, timestamp = timestamp, batchId = metadataLogCurrentOffset)
      }.toArray)

      if (addSuccess) {
        logInfo(s"Log offset set to $metadataLogCurrentOffset with ${batchFiles.size} new files")
        if (skipHeadWithEventSize) {
          val info = new java.util.HashMap[String, (Long, String)](math.max(16, batchFiles.size * 2))
          batchFiles.foreach { f =>
            for (size <- f.sizeBytes; tag <- f.eTag if tag.nonEmpty) info.put(f.filePath, (size, tag))
          }
          knownFileInfo.put(metadataLogCurrentOffset, info)
        }
        val messageIds = batchFiles.map {
          case FileMetadata(path, _, messageId, _, _, _) =>
            fileCache.markProcessed(path)
            logDebug(s"New file in fetchMaxOffset: $path")
            messageId
        }.toList

        queueClient.handleProcessedMessageBatch(messageIds.flatten)
      }
      else {
        throw new S3ConnectorMetalogAddException(s"BatchId ${metadataLogCurrentOffset} already exists.")
      }

    }
    else if (sourceOptions.reprocessState != ReprocessStates.NoReprocess) {
      logWarning("This is a reprocessing run. No new data are fetched from the queue."
        + " To resume the new data processing, restart the application without reprocessing parameters.")
    }

    val numPurged = purgeCache()

    logDebug(
      s"""
         |Number of files selected for batch = ${batchFiles.size}
         |Number of files purged from tracking map = ${numPurged.getOrElse(0)}
       """.stripMargin)

    FileStreamSourceOffset(metadataLogCurrentOffset)
  }

  override def getOffset: Option[Offset] = reportTimeTaken ("getOffset") {
    Some(fetchMaxOffset()).filterNot(_.logOffset == -1)
  }

  override def commit(end: Offset): Unit = {
    val committed = FileStreamSourceOffset(end).logOffset
    knownFileInfo.keySet().removeIf(new java.util.function.Predicate[Long] {
      override def test(id: Long): Boolean = id <= committed
    })
    purgeCache()
    metadataLog.commit()
    logQueueClientMetrics()
    logParkedFiles()
  }

  override def stop(): Unit = {
    try {
      queueClient.close()
    }
    finally {
      metadataLog.close()
    }

    logQueueClientMetrics()
    logParkedFiles()
  }

  /**
   * Spark puts these in the progress of the query (sources[].metrics, also in its log line): the running count of the
   * notifications that the exclusions dropped, for the total and for each entry, and, when the job parks or skips the
   * files it cannot read, the running count of those files for the total and for each source bucket. Cumulative and
   * without side effects, so the log report of each commit is not affected; the application turns them into metrics.
   * Empty when no exclusion is configured and unreadable files are not parked or skipped.
   */
  override def metrics(latestConsumedOffset: java.util.Optional[org.apache.spark.sql.connector.read.streaming.Offset]
                      ): java.util.Map[String, String] =
    UnreadableBuckets.merged(exclusionCounters.sourceMetricsOrEmpty(), unreadableBuckets.map(_.value))

  override def toString: String = s"S3ConnectorSource[${queueClient.queueUrl}]"

  private def purgeCache(): Option[Int] = {
    Try(fileCache.purge()) match {
      case Success(cnt) =>
        logDebug(s"Successfully purged ${cnt} entries in sqsFileCache")
        Some(cnt)
      case Failure(e) =>
        logError("failed to purge fileCache", e)
        None
    }
  }

  // The executors count the files they parked in an accumulator, the driver reads it when a batch is committed.
  private def logParkedFiles(): Unit = {
    // The report is taken even when the line is off, so the counts of a period are never carried over to a later line.
    exclusionCounters.takeReport().foreach { report =>
      if (logExcludedCounts) logWarning(ExclusionCounters.periodLine(report))
    }
    parkedFileCounter.foreach { counter =>
      val total = counter.sum
      if (total > parkedFilesLogged) {
        val n = total - parkedFilesLogged
        if (unreadableFileAction == UnreadableFileAction.Park) {
          logWarning(s"s3conn parked $n unreadable files (access denied) in the queue " +
            s"${parkingQueueUrl.getOrElse("")}; $total files parked since the query started")
        } else {
          logWarning(s"s3conn skipped $n unreadable files (access denied), their notifications are not kept; " +
            s"$total files skipped since the query started")
        }
        parkedFilesLogged = total
      }
    }
  }

  private def logQueueClientMetrics(): Unit = {
    Try(queueClient.metrics.json) match {
      case Success(metricsString) =>
        logInfo(s"queueClient metrics: ${metricsString}")
      case Failure(e) =>
        logError("failed to get queueClient.metrics", e)
    }
  }

}

object S3ConnectorSource {
  val REPROCESS_LOCK_FILE = "/reprocess.lock"

  // DataSource glob-expands a path with any of these characters; '\' is the glob escape.
  private val GlobChars = "\\*?[]{}"

  // The path is the URL-decoded S3 key, so it can hold characters that are not legal in a URI
  // (space, '%', ...). Path(String) quotes them; new URI(path) threw URISyntaxException.
  // Glob characters are escaped so a key such as "a[1].csv" or "a*b.csv" is read as that one object.
  // The direct reader opens the key as it is, so no glob escaping. The path is the URL-decoded S3 key: Path(String)
  // quotes what is not legal in a URI (space, '%', ...), where new URI(path) threw for a space and decoded a literal
  // "%20" into a different key.
  private[connector] def toReadPath(path: String): String = new Path(path).toString

  private[connector] def toDataSourcePath(path: String): String =
    new Path(path.flatMap(c => if (GlobChars.indexOf(c) >= 0) "\\" + c else c.toString)).toString
}


