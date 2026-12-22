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

import org.scalacheck.{Arbitrary, Gen}
import org.scalacheck.rng.Seed
import org.scalatest.funsuite.AnyFunSuite

class RDDGeneratorTest extends AnyFunSuite with SharedSparkContext {

  private def sample[T](gen: Gen[T], size: Int, seed: Long = 42L): T =
    gen.pureApply(Gen.Parameters.default.withSize(size), Seed(seed))

  test("elements within a partition are not all the same") {
    val rdd = sample(
      RDDGenerator.genRDD[Long](sc)(Arbitrary.arbitrary[Long]), size = 100)
    val partitions = rdd.glom().collect().filter(_.length > 1)
    assert(partitions.nonEmpty)
    partitions.foreach { elements =>
      assert(elements.distinct.length > 1,
        s"the generator repeated ${elements.head} ${elements.length} times")
    }
  }

  test("recomputing a generated RDD gives the same elements") {
    val rdd = sample(
      RDDGenerator.genRDD[Long](sc)(Arbitrary.arbitrary[Long]), size = 50)
    assert(rdd.collect().toSeq === rdd.collect().toSeq)
  }

  test("generators which discard some values are retried") {
    val evens = Arbitrary.arbitrary[Int].suchThat(_ % 2 == 0)
    val rdd = sample(RDDGenerator.genRDD[Int](sc)(evens), size = 100)
    val elements = rdd.collect()
    assert(elements.length === 100)
    assert(elements.forall(_ % 2 == 0))
  }

  test("minPartitions can be larger than the number of elements") {
    val rdd = sample(
      RDDGenerator.genRDD[Int](sc, minPartitions = 10)(Gen.const(1)), size = 1)
    assert(rdd.count() === 1)
    assert(rdd.getNumPartitions >= 10)
  }
}
