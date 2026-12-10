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
package com.holdenkarau.spark.testing

/** VARIANT only exists in Spark 4.0+. */
class VariantComparisonTest extends ScalaDataFrameSuiteBase {

  test("unordered exact comparison of variant columns") {
    // Spark can not group by a variant, so it is compared by its JSON form.
    val df = spark.sql("SELECT parse_json('{\"a\": 1}') AS v, map('k', parse_json('2')) AS m " +
      "UNION ALL SELECT parse_json('[1, 2]') AS v, map('k', parse_json('3')) AS m")
    assertDataFrameNoOrderEquals(df, df.orderBy(org.apache.spark.sql.functions.rand()))
    intercept[org.scalatest.exceptions.TestFailedException] {
      assertDataFrameNoOrderEquals(df,
        spark.sql("SELECT parse_json('{\"a\": 2}') AS v, map('k', parse_json('2')) AS m " +
          "UNION ALL SELECT parse_json('[1, 2]') AS v, map('k', parse_json('3')) AS m"))
    }
    // The tolerant path sorts on the same keys.
    assertDataFrameEquals(df, df, DataFrameEqualityOptions(tol = 0.1, checkRowOrder = false))
  }
}
