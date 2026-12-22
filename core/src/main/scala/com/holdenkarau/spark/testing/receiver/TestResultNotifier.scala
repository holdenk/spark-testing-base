package com.holdenkarau.spark.testing.receiver

import java.io._
import java.nio.file.Files
import java.util.UUID

import org.apache.commons.io.FileUtils
import org.apache.spark.Logging

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.{blocking, Future}

/**
  * Provides a mechanism that records -- into a temp directory in the local file
  * system -- the results of running user-provided code that generates a
  * [[org.apache.spark.streaming.dstream.DStream]], as well as a getResults()
  * method which returns a [[Future]] that provides access to a list of those
  * recorded results.
  *
  * Note that the temp directory will be deleted after getResults() is called.
  * We could consider replacing the heavyweight method of writing to files by
  * a lighter weight mechanism like broadcast variables in a subsequent
  * release (although our first attempt at this failed.)
  *
  * @param resultsDirPath - path of the directory where results will be written.
  *
  * @param numExpectedResults - the number of individual items that the code
  *                           under test is expected to write into
  *                           the [[org.apache.spark.streaming.dstream.DStream]]
  *                           it produces. Note that the value of this parameter will
  *                           most typically be calculated from the number of
  *                           elements in the list passed as
  *                           [[InputStreamTestingContext.dStreamCreationFunc()]].)
  *
  *
  * @tparam T - the type of object written into the DStream under test.
  */
class TestResultNotifier[T](val resultsDirPath: String,
                            val numExpectedResults: Int)
  extends Logging  with Serializable {

  private[receiver] val resultsDataFilePath: String =
    resultsDirPath + File.separator + "results.dat"
  private[receiver] val doneSentinelFilePath: String =
    resultsDirPath + File.separator + "results.done"

  /** The completely written results, ones still being written have another name. */
  private def resultFiles(resultsDirPath: String): List[File] =
    new File(resultsDirPath).listFiles.filter(_.getName.startsWith("results.dat")).toList

  def countOfResultsEqualsExpected(resultsDirPath: String): Boolean =
    resultFiles(resultsDirPath).length >= numExpectedResults

  /**
    * Use Java serialization to write out an item produced by  user-provided code
    * that generates a [[org.apache.spark.streaming.dstream.DStream]] to a
    * directory which will be monitored by the getResults method.
    *
    * @param result - the item to record
    */
  def recordResult(result: T): Unit = {
    logInfo(s"TestResultNotifier recording results: $result")

    try {
      // Write to another name first, so that a result is never counted (and
      // read) by another task while it is only partly written.
      val id = UUID.randomUUID().toString
      val partial = new File(resultsDirPath, "partial" + id)
      val oos = new ObjectOutputStream(new FileOutputStream(partial))
      try oos.writeObject(result) finally oos.close()
      Files.move(partial.toPath, new File(resultsDataFilePath + id).toPath)
      if (countOfResultsEqualsExpected(resultsDirPath)) {
        new File (doneSentinelFilePath).mkdir()   // sentinel file: marks as 'done'
      }
    } catch {
      case  e: Throwable=>
        throw new RuntimeException(
          s"util.TestResultNotifier could not record result: $result", e)
    }
  }

  /**
    * Returns a Future which provides access to  a List of all items recorded by
    * the recordResult() method. The Future will be completed when the number
    * of items record reaches
    * [[TestResultNotifier.numExpectedResults]]. If more than this number of
    * items is written the extra items are not guaranteed to be present
    * in the Future[List] returned by this method.
    */
  def getResults : Future[List[T]] = {
    val sentinelFile = new File(doneSentinelFilePath)

    Future {
      // Tell the thread pool that this blocks, so tests which time out waiting
      // for results do not use up all of its threads.
      blocking {
        while (!sentinelFile.exists()) {
          Thread.sleep(10)
        }
      }
      val results = resultFiles(resultsDirPath).map { file =>
        val ois = new ObjectInputStream(new FileInputStream(file))
        try ois.readObject().asInstanceOf[T] finally ois.close()
      }
      logInfo(s"returning results: $results")
      FileUtils.deleteDirectory(new File(resultsDirPath))
      results
    }
  }
}

/**
  * Factory for a TestResultNotifier which creates the temp directory into which results will be recorded, and
  * initializes the  TestResultNotifier to expect the given number of result items to be written into this directory.
  */

object TestResultNotifierFactory extends Logging {
  def getForNResults[T](numExpectedResults: Int): TestResultNotifier[T] = {
    val path = Files.createTempDirectory("test-results").toAbsolutePath.toString
    logInfo(s"initializing TestResultNotifier pointed to this directory: $path")
    new TestResultNotifier[T](path, numExpectedResults)
  }
}
