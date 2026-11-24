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

import com.amazonaws.spark.sql.streaming.connector.S3ConnectorSourceOptions.{BASE_PATH, PATH_GLOB_FILTER}
import com.amazonaws.spark.sql.streaming.connector.TestUtils.doReturnMock
import com.amazonaws.spark.sql.streaming.connector.metadataLog.S3MetadataLog
import org.mockito.ArgumentMatchers.{any, eq => meq}
import org.mockito.Mockito.mock
import org.scalatest.matchers.should.Matchers.convertToAnyShouldWrapper

class S3ConnectorFileValidatorSuite  extends S3ConnectorTestBase {


  val defaultTs: Long = 1000L

  val mockFileCache = mock(classOf[S3ConnectorFileCache[String]])
  val mockMetadataLog = mock(classOf[S3MetadataLog])

  doReturnMock(FileCacheNewFileResults.Ok).when(mockFileCache).isNewFile(any())
  doReturnMock(100L).when(mockFileCache).lastPurgeTimestamp
  doReturnMock(true).when(mockMetadataLog).isNewFile(any(), any())
  doReturnMock(Option.empty[Long]).when(mockFileCache).timestampOf(any())
  doReturnMock(Option.empty[Long]).when(mockMetadataLog).getFile(any())

  test("isValidNewFile fileFilter not set") {
    doReturnMock(FileCacheNewFileResults.ExistInCacheNotProcessed).when(mockFileCache).isNewFile(meq("/path/test1"))
    doReturnMock(FileCacheNewFileResults.ExistInCacheProcessed).when(mockFileCache).isNewFile(meq("/path/test2"))
    doReturnMock(false).when(mockMetadataLog).isNewFile(meq("/path/test3"), any())

    val validator = new S3ConnectorFileValidator(
      S3ConnectorSourceOptions(defaultOptionMap),
      mockFileCache, mockMetadataLog
    )

    validator.isValidNewFile("/path/test0", defaultTs) shouldBe FileValidResults.Ok
    validator.isValidNewFile("/path/test1", defaultTs) shouldBe FileValidResults.ExistInCacheNotProcessed
    validator.isValidNewFile("/path/test2", defaultTs) shouldBe FileValidResults.ExistInCacheProcessed
    validator.isValidNewFile("/path/test3", defaultTs) shouldBe FileValidResults.PersistedInMetadataLog
    validator.isValidNewFile("/path/test1", 10L) shouldBe FileValidResults.FileExpired
  }


  test("isValidNewFile fileFilter set to *.csv") {
    val validator = new S3ConnectorFileValidator(
      S3ConnectorSourceOptions(defaultOptionMap + (PATH_GLOB_FILTER -> "*1.csv")),
      mockFileCache, mockMetadataLog
    )

    validator.isValidNewFile("/path/test1", defaultTs) shouldBe FileValidResults.PatternNotMatch
    validator.isValidNewFile("/path/test1.csv", defaultTs) shouldBe FileValidResults.Ok
    validator.isValidNewFile("/path/test21.csv", defaultTs) shouldBe FileValidResults.Ok
    validator.isValidNewFile("/path/test2.csv", defaultTs) shouldBe FileValidResults.PatternNotMatch
    validator.isValidNewFile("/path/test1.json", defaultTs) shouldBe FileValidResults.PatternNotMatch

  }


  test("isValidNewFile fileFilter set to partition=1*") {
    val validator = new S3ConnectorFileValidator(
      S3ConnectorSourceOptions(defaultOptionMap + (PATH_GLOB_FILTER -> "*/partition=1*/*")),
      mockFileCache, mockMetadataLog
    )

    validator.isValidNewFile("/path/partition=1/test1", defaultTs) shouldBe FileValidResults.Ok
    validator.isValidNewFile("/path/partition=11/test1.csv", defaultTs) shouldBe FileValidResults.Ok
    validator.isValidNewFile("/path/partition=2/test1.csv", defaultTs) shouldBe FileValidResults.PatternNotMatch

  }

  test("isValidNewFile skips and counts files outside basePath") {
    val validator = new S3ConnectorFileValidator(
      S3ConnectorSourceOptions(defaultOptionMap + (BASE_PATH -> "s3a://bucket/root/")),
      mockFileCache, mockMetadataLog
    )

    validator.isValidNewFile("s3://bucket/root/a.csv", defaultTs) shouldBe FileValidResults.Ok
    validator.isValidNewFile("s3://bucket/root/p=1/a.csv", defaultTs) shouldBe FileValidResults.Ok
    validator.isValidNewFile("s3://other/root/a.csv", defaultTs) shouldBe FileValidResults.OutsideBasePath
    validator.isValidNewFile("s3://bucket/rootx/a.csv", defaultTs) shouldBe FileValidResults.OutsideBasePath
    validator.isValidNewFile("s3://bucket/root/../x/a.csv", defaultTs) shouldBe FileValidResults.OutsideBasePath
    validator.isValidNewFile("s3://bucket/a.csv", defaultTs) shouldBe FileValidResults.OutsideBasePath
    validator.outsideBasePathCount shouldBe 4
  }

  test("isUnder") {
    S3ConnectorFileValidator.isUnder("s3://b/root", "s3://b/root/") shouldBe true
    S3ConnectorFileValidator.isUnder("s3://b/any/key.csv", "s3://b/") shouldBe true
    S3ConnectorFileValidator.isUnder("s3://b/any/key.csv", "s3://b") shouldBe true
    S3ConnectorFileValidator.isUnder("s3://b2/key.csv", "s3://b") shouldBe false
    S3ConnectorFileValidator.isUnder("s3://b/root/with space.csv", "s3://b/root") shouldBe true
  }

  test("isValidParkedFile reads a parked file again even if it was processed, persisted or is old") {
    doReturnMock(FileCacheNewFileResults.ExistInCacheProcessed).when(mockFileCache).isNewFile(meq("/path/parked1"))
    doReturnMock(FileCacheNewFileResults.ExistInCacheNotProcessed).when(mockFileCache).isNewFile(meq("/path/parked2"))
    doReturnMock(false).when(mockMetadataLog).isNewFile(meq("/path/parked3"), any())

    val validator = new S3ConnectorFileValidator(
      S3ConnectorSourceOptions(defaultOptionMap),
      mockFileCache, mockMetadataLog
    )

    // the same files are refused as new files ...
    validator.isValidNewFile("/path/parked1", defaultTs) shouldBe FileValidResults.ExistInCacheProcessed
    validator.isValidNewFile("/path/parked3", defaultTs) shouldBe FileValidResults.PersistedInMetadataLog
    // ... but accepted when they come back from the parking queue
    validator.isValidParkedFile("/path/parked1", 5000L) shouldBe FileValidResults.Ok
    validator.isValidParkedFile("/path/parked3", 5000L) shouldBe FileValidResults.Ok
    validator.isValidParkedFile("/path/never-seen", 5000L) shouldBe FileValidResults.Ok
    // a copy already waiting for its batch is still a duplicate
    validator.isValidParkedFile("/path/parked2", 5000L) shouldBe FileValidResults.ExistInCacheNotProcessed
  }

  test("a second copy of a parked notification is a duplicate once the file was planned after it was parked") {
    // planned at 9000 (the redrive of the first copy), parked at 5000: the copy is a duplicate
    doReturnMock(Some(9000L)).when(mockFileCache).timestampOf(meq("/path/dup-in-cache"))
    doReturnMock(Some(9000L)).when(mockMetadataLog).getFile(meq("/path/dup-in-log"))
    // planned at 2000 (the original notification), parked at 5000: not a duplicate, the file has to be read again
    doReturnMock(Some(2000L)).when(mockFileCache).timestampOf(meq("/path/first-in-cache"))
    doReturnMock(Some(2000L)).when(mockMetadataLog).getFile(meq("/path/first-in-log"))
    // planned at 6000 by the first redrive, then parked again at 7000 (still 403): the new copy is read again
    doReturnMock(Some(6000L)).when(mockFileCache).timestampOf(meq("/path/parked-again"))

    val validator = new S3ConnectorFileValidator(
      S3ConnectorSourceOptions(defaultOptionMap),
      mockFileCache, mockMetadataLog
    )

    validator.isValidParkedFile("/path/dup-in-cache", 5000L) shouldBe FileValidResults.ExistInCacheProcessed
    validator.isValidParkedFile("/path/dup-in-log", 5000L) shouldBe FileValidResults.PersistedInMetadataLog
    validator.isValidParkedFile("/path/first-in-cache", 5000L) shouldBe FileValidResults.Ok
    validator.isValidParkedFile("/path/first-in-log", 5000L) shouldBe FileValidResults.Ok
    validator.isValidParkedFile("/path/parked-again", 7000L) shouldBe FileValidResults.Ok
    // an unreadable parking time (Long.MaxValue) always reads the file
    validator.isValidParkedFile("/path/dup-in-cache", Long.MaxValue) shouldBe FileValidResults.Ok
  }

  test("an excluded path outside basePath is reported as excluded, so its message is always deleted") {
    val exclusions = PathExclusions.parse(Some("elsewhere-bucket/already-logged-"))
    val validator = new S3ConnectorFileValidator(
      S3ConnectorSourceOptions(defaultOptionMap + (BASE_PATH -> "s3a://bucket/root/")),
      mockFileCache, mockMetadataLog, exclusions
    )

    // outside basePath and excluded: excluded wins, for a normal and for a parked notification
    validator.isValidNewFile("s3://elsewhere-bucket/already-logged-1/f", defaultTs) shouldBe FileValidResults.PathExcluded
    validator.isValidParkedFile("s3://elsewhere-bucket/already-logged-1/f", 5000L) shouldBe FileValidResults.PathExcluded
    // outside basePath and not excluded: still skipped as before
    validator.isValidNewFile("s3://elsewhere-bucket/other/f", defaultTs) shouldBe FileValidResults.OutsideBasePath
    validator.isValidParkedFile("s3://elsewhere-bucket/other/f", 5000L) shouldBe FileValidResults.OutsideBasePath
    // inside basePath: unchanged
    validator.isValidNewFile("s3://bucket/root/a.csv", defaultTs) shouldBe FileValidResults.Ok
    validator.isValidParkedFile("s3://bucket/root/a.csv", 5000L) shouldBe FileValidResults.Ok
  }

  test("isValidParkedFile still applies the path glob filter") {
    val validator = new S3ConnectorFileValidator(
      S3ConnectorSourceOptions(defaultOptionMap + (PATH_GLOB_FILTER -> "*.csv")),
      mockFileCache, mockMetadataLog
    )

    validator.isValidParkedFile("/path/test1.csv", 5000L) shouldBe FileValidResults.Ok
    validator.isValidParkedFile("/path/test1.json", 5000L) shouldBe FileValidResults.PatternNotMatch
  }

  test("excluded buckets and prefixes are dropped before any other check, also when parked") {
    doReturnMock(FileCacheNewFileResults.ExistInCacheProcessed).when(mockFileCache).isNewFile(meq("/path/x"))
    val exclusions = PathExclusions.parse(Some("egdp-bucket/already-logged-, whole-bucket"))
    val validator = new S3ConnectorFileValidator(
      S3ConnectorSourceOptions(defaultOptionMap),
      mockFileCache, mockMetadataLog, exclusions
    )

    validator.isValidNewFile("s3://egdp-bucket/already-logged-1/f", defaultTs) shouldBe FileValidResults.PathExcluded
    validator.isValidNewFile("s3://whole-bucket/any/f", defaultTs) shouldBe FileValidResults.PathExcluded
    // even a file that would be expired is reported as excluded, so the notification is dropped for the right reason
    validator.isValidNewFile("s3://whole-bucket/any/f", 10L) shouldBe FileValidResults.PathExcluded
    validator.isValidParkedFile("s3://whole-bucket/any/f", 5000L) shouldBe FileValidResults.PathExcluded
    validator.isValidNewFile("s3://egdp-bucket/other-prefix/f", defaultTs) shouldBe FileValidResults.Ok
    validator.isValidParkedFile("s3://egdp-bucket/other-prefix/f", 5000L) shouldBe FileValidResults.Ok
  }
}
