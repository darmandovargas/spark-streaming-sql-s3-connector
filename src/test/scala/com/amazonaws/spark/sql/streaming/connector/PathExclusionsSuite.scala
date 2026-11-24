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

import org.scalatest.matchers.should.Matchers.convertToAnyShouldWrapper

class PathExclusionsSuite extends S3ConnectorTestBase {

  test("nothing is excluded without the option") {
    PathExclusions.parse(None).isEmpty shouldBe true
    PathExclusions.parse(Some("  , ,")).isEmpty shouldBe true
    PathExclusions.parse(None).isExcluded("s3://any/key") shouldBe false
  }

  test("a bucket and prefix entry excludes the keys that start with the prefix, in that bucket only") {
    val ex = PathExclusions.parse(Some("logs-123-us-east-1/team-a-, s3://logs-123-us-east-1/exact/dir/"))

    ex.isExcluded("s3://logs-123-us-east-1/team-a-1/2026-11-20-04-14-56-ABC") shouldBe true
    ex.isExcluded("s3a://logs-123-us-east-1/team-a-2/x") shouldBe true
    ex.isExcluded("s3://logs-123-us-east-1/exact/dir/file") shouldBe true
    ex.isExcluded("s3://logs-123-us-east-1/team-b/x") shouldBe false
    ex.isExcluded("s3://logs-123-us-east-1/exact/dirty") shouldBe false
    // same prefix, other bucket, and a bucket whose name only starts like the excluded one
    ex.isExcluded("s3://logs-456-us-east-1/team-a-1/x") shouldBe false
    ex.isExcluded("s3://logs-123-us-east-1-other/team-a-1/x") shouldBe false
  }

  test("an entry with only the bucket excludes the whole bucket") {
    val ex = PathExclusions.parse(Some("s3://managed-by-egdp-bucket,other/pre"))

    ex.isExcluded("s3://managed-by-egdp-bucket/any/key") shouldBe true
    ex.isExcluded("s3://managed-by-egdp-bucket-2/any/key") shouldBe false
    ex.isExcluded("s3://other/pre/key") shouldBe true
    ex.isExcluded("s3://other/prefix-is-a-match-by-start") shouldBe true
    ex.isExcluded("s3://other/x/pre") shouldBe false
  }

  test("an entry without a bucket is a configuration error") {
    val e = intercept[IllegalArgumentException] { PathExclusions.parse(Some("/just/a/prefix")) }
    e.getMessage should include("the bucket is missing")
  }

  test("entryOf names the entry that excluded the path, as it is written in the option") {
    val ex = PathExclusions.parse(Some("whole-bucket,s3://logs-1/apiary-,logs-1/egdp-dev-,logs-2/a/"))

    ex.entryOf("s3://whole-bucket/any/key") shouldBe Some("whole-bucket")
    ex.entryOf("s3a://logs-1/apiary-123/x") shouldBe Some("logs-1/apiary-")
    ex.entryOf("s3://logs-1/egdp-dev-7/x") shouldBe Some("logs-1/egdp-dev-")
    ex.entryOf("s3://logs-2/a/b") shouldBe Some("logs-2/a/")
    ex.entryOf("s3://logs-1/other/x") shouldBe None
    ex.entryOf("s3://elsewhere/apiary-1/x") shouldBe None
    PathExclusions.empty.entryOf("s3://any/key") shouldBe None
    ex.entries shouldBe Seq("logs-1/apiary-", "logs-1/egdp-dev-", "logs-2/a/", "whole-bucket")
  }

  test("when two entries match, the longest prefix is the one that counts") {
    val ex = PathExclusions.parse(Some("b/team-,b/team-a-,b"))

    ex.entryOf("s3://b/team-a-1/x") shouldBe Some("b/team-a-")
    ex.entryOf("s3://b/team-b/x") shouldBe Some("b/team-")
    ex.entryOf("s3://b/other") shouldBe Some("b")
    ex.isExcluded("s3://b/other") shouldBe true
  }

  test("split leaves out the files of a replayed batch and counts them for each entry") {
    val ex = PathExclusions.parse(Some("egdp-bucket/apiary-,egdp-bucket/egdp-dev-,closed-bucket"))
    val batch = Seq(
      "s3://egdp-bucket/apiary-1/f1", "s3://egdp-bucket/apiary-2/f2", "s3://egdp-bucket/apiary-1/f3",
      "s3://egdp-bucket/egdp-dev-1/f4", "s3://closed-bucket/x/f5", "s3://other-bucket/f6", "s3://egdp-bucket/new-service/f7")

    val (kept, skipped) = ex.split(batch)(identity)

    kept shouldBe Seq("s3://other-bucket/f6", "s3://egdp-bucket/new-service/f7")
    skipped shouldBe Map("egdp-bucket/apiary-" -> 3L, "egdp-bucket/egdp-dev-" -> 1L, "closed-bucket" -> 1L)
    // nothing excluded, nothing counted
    PathExclusions.empty.split(batch)(identity) shouldBe ((batch, Map.empty[String, Long]))
    ex.split(Seq("s3://other-bucket/f6"))(identity) shouldBe ((Seq("s3://other-bucket/f6"), Map.empty[String, Long]))
  }

  test("keys with spaces and special characters are matched as they are, without decoding") {
    val ex = PathExclusions.parse(Some("b/dir with space/a+b%41"))
    ex.isExcluded("s3://b/dir with space/a+b%41/file") shouldBe true
    ex.isExcluded("s3://b/dir with space/a b%41/file") shouldBe false
  }
}
