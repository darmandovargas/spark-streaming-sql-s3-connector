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

import org.apache.hadoop.fs.Path
import org.scalatest.matchers.should.Matchers.convertToAnyShouldWrapper

class S3ConnectorSourceReadPathSuite extends S3ConnectorTestBase {

  private val keys = Seq(
    "plain/2026-11-20-04-14-56-C0C8974DD141E68A",
    "dir with space/file name.gz",
    "100%/literal%20percent",
    "plus+sign/a+b",
    "hash#and?query=1/x",
    "colon:in/the:key",
    "café/中文/🚀.txt")

  test("the read path keeps the key of any valid S3 object, so the reader opens the object that was notified") {
    keys.foreach { key =>
      val readPath = S3ConnectorSource.toReadPath(s"s3://my-bucket/$key")
      val uri = new Path(readPath).toUri
      uri.getAuthority shouldBe "my-bucket"
      uri.getPath shouldBe s"/$key"
    }
  }

  test("the parking handler gets the bucket and the key back from the read path") {
    keys.foreach { key =>
      UnreadableFileHandler.splitPath(S3ConnectorSource.toReadPath(s"s3://my-bucket/$key")) shouldBe (("my-bucket", key))
    }
  }

  test("the read path of the direct reader does not escape glob characters, the listing path does") {
    S3ConnectorSource.toReadPath("s3://b/a[1]*.gz") shouldBe "s3://b/a[1]*.gz"
    S3ConnectorSource.toDataSourcePath("s3://b/a[1]*.gz") shouldBe "s3://b/a\\[1\\]\\*.gz"
  }
}
