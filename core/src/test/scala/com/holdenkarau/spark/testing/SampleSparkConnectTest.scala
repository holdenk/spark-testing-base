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

import com.holdenkarau.spark.testing.connect.ConnectBridge

/**
 * Demonstrates that adding `with ConnectEnabled` to an existing
 * ScalaDataFrameSuiteBase test makes everything go through Spark Connect.
 * Same assertion methods, same `spark` session -- just routed through Connect.
 *
 * On Spark 4.0+, the primary `spark` session is replaced with a Connect
 * client session so all operations go through the Connect protocol.
 * On Spark 3.5.x, the Connect gRPC server runs and the shaded
 * `ConnectBridge` validates gRPC routing end-to-end. The primary `spark`
 * session stays classic on 3.5 due to spark-sql / spark-connect-client-jvm
 * classpath conflicts; use `isConnectSession` to gate Connect-only tests.
 */
class SampleSparkConnectTest extends ScalaDataFrameSuiteBase
    with ConnectEnabled {

  test("Connect gRPC server is reachable via shaded bridge") {
    assert(isConnectServerActive,
      "ConnectBridge should be active after beforeAll")
    val rows = ConnectBridge.executeSql("SELECT 1 as value")
    assert(rows.length === 1)
    assert(rows(0)(0) === 1)
  }

  test("Connect bridge returns same results as classic session") {
    import spark.implicits._
    Seq(("Alice", 30), ("Bob", 25)).toDF("name", "age")
      // A global temp view, the bridge uses its own session on the Connect server.
      .createOrReplaceGlobalTempView("connect_test_people")
    val query = "SELECT name FROM global_temp.connect_test_people WHERE age > 26"
    // Execute via classic session
    val classicRows = spark.sql(query)
      .collect().map(_.getString(0)).toSet
    // Execute the same query via the shaded Connect bridge
    val connectRows = ConnectBridge.executeSql(query)
      .map(_(0).asInstanceOf[String]).toSet
    assert(classicRows === connectRows,
      "Connect bridge should return the same results as classic session")
  }

  test("verify Connect session - .rdd should fail on 4.0+") {
    assume(isConnectSession, "Not a Connect session (requires Spark 4.0+)")
    import spark.implicits._
    val df = Seq(1, 2, 3).toDF("value")
    // .rdd is not available over Connect -- if this doesn't throw,
    // we're not actually going through Connect
    intercept[Exception] {
      df.rdd.count()
    }
  }

  test("create and query a DataFrame through Connect") {
    import spark.implicits._

    val df = Seq(("Alice", 30), ("Bob", 25), ("Charlie", 35))
      .toDF("name", "age")

    assert(df.count() === 3)
    assert(df.columns.toSeq === Seq("name", "age"))
  }

  test("sqlContext goes through the same session as spark") {
    assert(sqlContext.sparkSession eq spark)
    assert(sqlContext.sql("SELECT 1 AS value").collect().map(_.getInt(0)) === Array(1))
  }

  test("SQL queries work through Connect") {
    import spark.implicits._

    val df = Seq(("Alice", 30), ("Bob", 25))
      .toDF("name", "age")
    df.createOrReplaceTempView("people")

    val result = spark.sql("SELECT name FROM people WHERE age > 26")
    val names = result.collect().map(_.getString(0))
    assert(names.toSet === Set("Alice"))
  }

  test("dataframe should be equal to itself") {
    import spark.implicits._
    val df = Seq(1, 2, 3).toDF("value")
    assertDataFrameEquals(df, df)
  }

  test("unequal dataframes should not be equal") {
    import spark.implicits._
    val df1 = Seq(1, 2, 3).toDF("value")
    val df2 = Seq(1, 2, 99).toDF("value")
    intercept[org.scalatest.exceptions.TestFailedException] {
      assertDataFrameEquals(df1, df2)
    }
  }

  test("dataframe should be equal with different order of rows") {
    import spark.implicits._
    val df1 = Seq(("a", 1), ("b", 2), ("c", 3)).toDF("key", "value")
    val df2 = Seq(("c", 3), ("a", 1), ("b", 2)).toDF("key", "value")
    assertDataFrameNoOrderEquals(df1, df2)
  }

  test("unequal dataframe with different order should not equal") {
    import spark.implicits._
    val df1 = Seq(("a", 1), ("b", 2)).toDF("key", "value")
    val df2 = Seq(("a", 1), ("c", 3)).toDF("key", "value")
    intercept[org.scalatest.exceptions.TestFailedException] {
      assertDataFrameNoOrderEquals(df1, df2)
    }
  }

  test("dataframe approx expected") {
    import spark.implicits._
    val df1 = Seq(1.0, 2.0, 3.0).toDF("value")
    val df2 = Seq(1.001, 2.001, 3.001).toDF("value")
    intercept[org.scalatest.exceptions.TestFailedException] {
      assertDataFrameApproximateEquals(df1, df2, 1E-5)
    }
    assertDataFrameApproximateEquals(df1, df2, 0.01)
  }

  test("empty dataframes should be equal") {
    import spark.implicits._
    val empty1 = Seq.empty[Int].toDF("value")
    val empty2 = Seq.empty[Int].toDF("value")
    assertDataFrameEquals(empty1, empty2)
    assertDataFrameNoOrderEquals(empty1, empty2)
  }

  test("unequal length dataframes should not be equal") {
    import spark.implicits._
    val df1 = Seq(1, 2, 3).toDF("value")
    val df2 = Seq(1, 2).toDF("value")
    intercept[org.scalatest.exceptions.TestFailedException] {
      assertDataFrameEquals(df1, df2)
    }
    intercept[org.scalatest.exceptions.TestFailedException] {
      assertDataFrameNoOrderEquals(df1, df2)
    }
  }

  test("NaN and infinities through Connect (SPARK-59514)") {
    import spark.implicits._
    val nan = Seq(Double.NaN).toDF("v")
    val one = Seq(1.0).toDF("v")
    intercept[org.scalatest.exceptions.TestFailedException] {
      assertDataFrameEquals(nan, one, DataFrameEqualityOptions(tol = 10.0))
    }
    intercept[org.scalatest.exceptions.TestFailedException] {
      assertDataFrameEquals(Seq(Double.PositiveInfinity).toDF("v"),
        Seq(Double.NegativeInfinity).toDF("v"), DataFrameEqualityOptions(rtol = 1.0))
    }
    assertDataFrameEquals(nan, Seq(Double.NaN).toDF("v"))
  }

  test("array tolerance and unordered tolerance through Connect") {
    import spark.implicits._
    val expected = Seq((1, Seq(1.0, 2.0)), (2, Seq(3.0))).toDF("id", "values")
    val close = Seq((2, Seq(3.05)), (1, Seq(1.05, 2.05))).toDF("id", "values")
    assertDataFrameEquals(expected, close,
      DataFrameEqualityOptions(tol = 0.1, checkRowOrder = false))
    val message = intercept[org.scalatest.exceptions.TestFailedException] {
      assertDataFrameEquals(expected, close,
        DataFrameEqualityOptions(tol = 0.01, checkRowOrder = false))
    }.getMessage
    assert(message.contains("2 of 2 rows differ"))
  }
}
