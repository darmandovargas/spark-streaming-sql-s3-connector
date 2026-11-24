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

import com.amazonaws.spark.sql.streaming.connector.FileValidResults.FileValidResult
import com.amazonaws.spark.sql.streaming.connector.metadataLog.S3MetadataLog
import java.util.concurrent.atomic.AtomicLong

import org.apache.hadoop.fs.{GlobPattern, Path}

import org.apache.spark.internal.Logging

class S3ConnectorFileValidator (sourceOptions: S3ConnectorSourceOptions,
                                fileCache: S3ConnectorFileCache[_],
                                metadataLog: S3MetadataLog,
                                exclusions: PathExclusions = PathExclusions.empty) extends Logging {

  private val globber = sourceOptions.pathGlobFilter.map(new GlobPattern(_))

  private val outsideBasePath = new AtomicLong(0)

  /** Number of files skipped because they were not under basePath. */
  def outsideBasePathCount: Long = outsideBasePath.get

  /**
   * A notification that came back from the parking queue: the file was planned in a batch before (it is in the cache
   * as processed and in the metadata log) but it could not be read, so it must be read again. The age is not checked
   * (the notification is old by design) and a copy that is already waiting in the cache is a duplicate.
   *
   * A second copy of the same parked notification (the task that parked it was retried, or its batch was replayed)
   * must not read the file twice: if the file was planned after the notification was parked (the first copy already
   * came back and was planned, its time is the time of that redrive) the copy is a duplicate. The planned time comes
   * from the cache, or from the metadata log, which keeps it for maxFileAge.
   */
  def isValidParkedFile(filePath: String, parkedAtMs: Long): FileValidResult = {
    if (exclusions.isExcluded(filePath)) {
      FileValidResults.PathExcluded
    } else if (sourceOptions.basePath.exists(b => !S3ConnectorFileValidator.isUnder(filePath, b))) {
      FileValidResults.OutsideBasePath
    } else if (globber.exists(p => !p.matches(filePath))) {
      FileValidResults.PatternNotMatch
    } else if (fileCache.isNewFile(filePath) == FileCacheNewFileResults.ExistInCacheNotProcessed) {
      FileValidResults.ExistInCacheNotProcessed
    } else if (fileCache.timestampOf(filePath).exists(_ >= parkedAtMs)) {
      FileValidResults.ExistInCacheProcessed
    } else if (fileCache.timestampOf(filePath).isEmpty && metadataLog.getFile(filePath).exists(_ >= parkedAtMs)) {
      FileValidResults.PersistedInMetadataLog
    } else {
      FileValidResults.Ok
    }
  }

  def isValidNewFile(filePath: String, timestamp: Long) : FileValidResult = {
    // An excluded path is dropped first, whatever the other checks say: the file is logged by another service and must
    // not be read here, and its message is deleted for sure (an OutsideBasePath one is kept when the messages of a
    // consumer error are kept).
    if (exclusions.isExcluded(filePath)) return FileValidResults.PathExcluded
    if (sourceOptions.basePath.exists(b => !S3ConnectorFileValidator.isUnder(filePath, b))) {
      val n = outsideBasePath.incrementAndGet()
      // the consumer logs the skipped message at WARN; keep the running count here
      logDebug(s"isValidNewFile ${filePath} is not under basePath ${sourceOptions.basePath.get}, " +
        s"skipped ($n so far)")
      return FileValidResults.OutsideBasePath
    }
    val lastPurgeTimestamp = fileCache.lastPurgeTimestamp
    globber.map( p => p.matches(filePath) ) match {
      case Some(true) | None =>
        if (timestamp < lastPurgeTimestamp) {
          logInfo(s"isValidNewFile ${filePath} has ts ${timestamp} " +
            s"is older than ${lastPurgeTimestamp}")
          FileValidResults.FileExpired
        } else {
          val cacheResult = fileCache.isNewFile(filePath)

          if (cacheResult == FileCacheNewFileResults.ExistInCacheProcessed) {
            FileValidResults.ExistInCacheProcessed
          } else if (cacheResult == FileCacheNewFileResults.ExistInCacheNotProcessed) {
            FileValidResults.ExistInCacheNotProcessed
          } else if (!metadataLog.isNewFile(filePath, lastPurgeTimestamp)) {
            FileValidResults.PersistedInMetadataLog
          } else {
            FileValidResults.Ok
          }
        }
      case Some(false) => FileValidResults.PatternNotMatch
    }
  }
}

object S3ConnectorFileValidator {
  /**
   * True if filePath is basePath or below it, after Path normalisation (so "a/../b" cannot escape).
   * The scheme is not compared (s3, s3a and s3n name the same bucket); the bucket is, when basePath has one.
   */
  def isUnder(filePath: String, basePath: String): Boolean = {
    val file = new Path(filePath).toUri
    val base = new Path(basePath).toUri
    val prefix = base.getPath.stripSuffix("/")
    val sameBucket = base.getAuthority == null || base.getAuthority == file.getAuthority
    sameBucket && (file.getPath == prefix || file.getPath.startsWith(prefix + "/"))
  }
}

object FileValidResults extends Enumeration {
  type FileValidResult = Value
  val Ok, PatternNotMatch, FileExpired, ExistInCacheProcessed, ExistInCacheNotProcessed, PersistedInMetadataLog,
    OutsideBasePath, PathExcluded = Value
}
