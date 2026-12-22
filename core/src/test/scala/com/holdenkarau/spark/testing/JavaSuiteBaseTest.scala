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

import org.scalatest.funsuite.AnyFunSuite

class JavaSuiteBaseTest extends AnyFunSuite {
  private val base = new JavaSuiteBase()

  test("compareArrays works for every element type") {
    base.compareArrays(Array(1, 2), Array(1, 2))
    base.compareArrays(Array(1.5, Double.NaN), Array(1.5, Double.NaN))
    base.compareArrays(Array(true), Array(true))
    base.compareArrays(Array("a", "b"), Array("a", "b"))
    intercept[AssertionError](base.compareArrays(Array(1.5), Array(2.5)))
    intercept[AssertionError](base.compareArrays(Array(1, 2), Array(2, 1)))
  }

  test("compareArrays can ignore the order without changing its input") {
    val unsorted = Array(3.0, 1.0, 2.0)
    base.compareArrays(unsorted, Array(1.0, 2.0, 3.0), sorted = true)
    assert(unsorted.toSeq === Seq(3.0, 1.0, 2.0))
  }
}
