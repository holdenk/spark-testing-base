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

import org.junit.Assert._

import java.util
import scala.reflect.ClassTag

class JavaSuiteBase extends SharedJavaSparkContext {
  /**
   * Utility wrapper around assertArrayEquals that resolves the types
   */
  def compareArrays[U: ClassTag](i1: Array[U], i2: Array[U], sorted: Boolean = false): Unit = {
    val (arr1, arr2) = if (sorted) (copyAndSort(i1), copyAndSort(i2)) else (i1, i2)
    assertArrayEquals(boxed(arr1), boxed(arr2))
  }

  def copyAndSort[U: ClassTag](array: Array[U]): Array[U] = {
    val copy = boxed(array)
    util.Arrays.sort(copy)
    copy.map(_.asInstanceOf[U])
  }

  /** A copy as objects, so one code path handles every primitive type. */
  private def boxed[U](array: Array[U]): Array[AnyRef] =
    array.map(_.asInstanceOf[AnyRef])
}
