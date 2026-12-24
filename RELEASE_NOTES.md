# 3.1.2
- Only publish against the first release of each Spark minor version (3.5.0, 4.0.0, 4.1.0, 4.2.0
  and 4.3.0) instead of every point release. If you use a point release such as Spark 4.1.4 depend
  on `4.1.0_3.1.2`, so `${spark.version}_3.1.2` only works when `spark.version` ends in `.0`.
# 3.1.0
- Drop support for Spark 2.4 and 3.0 - 3.4, the minimum supported version is now Spark 3.5.
  With no `-DsparkVersion` the build now defaults to 3.5.10.
- Add Spark 3.5.10, 4.0.5, 4.1.4 and 4.3.0 to the cross build.
- Spark 4.1 / 4.2: fix compiling `StructuredStreamingBase` (`MemoryStream` moved to
  `org.apache.spark.sql.execution.streaming.runtime` in Spark 4.1). Spark 4.1.2+
  and 4.2 build with Scala 2.13.18.
- Remove the experimental Spark Connect support (`ConnectEnabled` and the shaded Connect client),
  along with the `spark-connect` and `spark-connect-client-jvm` dependencies.
- Remove the `spark-testing-kafka-0_8` module. It was only built for Scala 2.11 (Spark 2), so
  it had not been published for any supported Spark version.
- DataFrame equality: non-finite values are handled explicitly (ports SPARK-59514). NaN is only
  equal to NaN and an infinity only to the same infinity, tolerances only apply to finite values.
  - **Python behaviour change**: `SQLTestCase.assertDataFrameEqual` used to treat NaN as equal to
    any number, so tests that were passing because of this will now fail.
- Scala: arrays from real DataFrames (`WrappedArray` / `ArraySeq`) now get numeric and timestamp
  tolerance. Previously only Scala `List`s did, so array columns were compared exactly.
- Scala: maps, `java.time.Instant` and `java.time.LocalDateTime` values get tolerance. Rows and arrays
  of different lengths are never equal. Mismatched value types fail the comparison rather than
  throwing `ClassCastException`.
- New `DataFrameEqualityOptions` for `assertDataFrameEquals` / `assertDatasetEquals`, modelled on
  PySpark's `assertDataFrameEqual`: `rtol` (relative tolerance), `checkRowOrder`,
  `ignoreNullable`, `ignoreColumnOrder`, `ignoreColumnName`, `ignoreColumnType`, `maxErrors` and
  `showOnlyDiff`. The defaults keep the existing behaviour.
- Python: `assertDataFrameEqual` gains the same options (`rtol`/`atol` alongside `tol`). It accepts
  lists of `Row`s, compares collected rows instead of using `.rdd` (so it also works on DataFrames
  from a Spark Connect session; `SQLTestCase` itself still starts a classic `SparkContext`), and
  raises an `AssertionError` with a readable diff. There is also a new `assertSchemaEqual`.
- Failure messages report how many rows differ, mark the differing fields, and (for unordered
  comparisons) list the rows whose counts differ.
- `assertColumnEquality` now catches rows where only one of the two columns is null.
- Maps with binary keys now compare equal when their contents are equal, and unordered exact
  comparisons work on Spark 4 `VARIANT` columns (compared by their JSON form).
- **Generators**: every element in a partition of a generated RDD, DataFrame or Dataset used to be
  the same value, now each element is generated separately. Property based tests see much more
  varied data, so they may find new failures. Generators which discard values (`suchThat`) are
  retried rather than failing, and `minPartitions` can be larger than the number of elements.
- `assertSmallDataFrameDataEquals` now counts duplicate rows. It used to compare sets of rows, so
  `[a, a, b]` was equal to `[a, b, b]`; tests that were passing because of this will now fail.
- DataFrames without any columns can be compared ignoring row order, and maps with NaN keys (or
  binary inside struct keys) compare equal when their contents are equal.
- `compareRDDWithOrder` no longer throws when only the result has a partitioner.
- `sqlContext` in the DataFrame suites always belongs to the suite's `spark` session.
- `compareArrays` (Java) supports floating point and boolean arrays.
- `PerTestSparkContext` calls `beforeAll` of the other traits it is mixed in with.
- Structured streaming tests stop their query, and input stream tests stop their
  `StreamingContext` when creating the stream fails.
- We no longer declare our own (older) versions of netty and zstd. Maven used those instead of the
  ones Spark needs when `spark-testing-base` was listed before Spark. sbt was not affected.
- Remove `Utils.startServiceOnPort` and `Utils.isBindCollision` (only the Kafka module used them)
  along with the `jetty-util` dependency, `EvilSessionTools`, and the `log4j.properties` in the
  jar, which log4j 2 ignores.
- Python: `StreamingTestCase.run_func(sort=True)` now sorts, it used to do nothing.
# 1.5.0
- Enable `struct` approx equality (recursive calling)
- Improve `java.math.BigDecimal` tolerance
- Add `scala.math.BigDecimal` tolerance
- Change `java.sql.Timestamp` tolerance:
  - New param tolTimestamp based on `java.time.Duration`
  - Previous timestamp tolerance was based on `tol` param
# 1.4.0
- Minimum supported version is now 2.4.8
- We have Scala 2.11,2.12, and 2.13 support
- Fix dependency that had CVE-2020-15250 (older versions you can work around by pinning junit forward)
- Add better Iceberg support
- Add better support for custom per-test SQL properties
- Simplify testing codegen & non-codegen expressions :D
# 1.0.0
- Minimum supported version of Spark is now 2.4
- Add support for Spark 3.0 & 3.0.1
- Drop scala 2.10.X & 2.11.X support
- Switch JDK target to JDK8 (drop JDK7 support)
- Clean up a lot of dead code (yay!)
# 0.10.0
- Add support for Spark 2.3.1, 2.1.3
- Add better sized generators
- Improve logging for differing output sizes
# 0.9.0
- Add Spark 2.1.2
- Add Spark 2.3.0
# 0.8.1
 - Add support for Spark 2.2.1
# 0.8.0
 - Add initial draft support for structured streaming.
# 0.7.4
 - Fix Scala 2.10 Spark 2.0.X, 2.1.X context reuse reflection issue.
# 0.7.3
 - Re-add Scala 2.10 support up to and including Spark 2.2.X series
 - Attempt to make it so that users doing SQL tests without Hive don't need the hive jars.
 - Don't reset the SparkSession provider when in reuse mode.
 - Add workaround for inaccessible active context info in Spark 2.0
 - Upgrade to Hadoop 2.8.1 for mini cluster
 - Change build env after travis changes
# 0.7.2
 - Add experimental support to for reusing a SparkContext/Session across multiple suites. For Spark 2.0+ only.
# 0.7.1
 - Upgrade mini cluster hadoop dependencies
 - Add support for Spark 2.2.0
 - YARNCluster now requires SPARK_HOME to be set so as to configure spark.yarn.jars (workaround for YARN bug from deprecated code in Spark 2.2).
# 0.7
 - Add Python RDD comparisons
 - Switch to JDK8 for Spark 2.1.1+
 - Add back Kafka tests
 - Make it easier to disable Hive support when running tests
 - Add Spark 2.1.1 to the build
 - Misc internal style cleanup (more help always welcome!)
 - README update
 - Some methods made protected which used to be public, recompile required.
# 0.6
 - Updated scalatest dependency to 3.0.1 (from 2.X) minor breaking changes with RNG
 - Updated scalacheck to 1.13.4
 - Added support for specifying custom generators for fields nested in `StructTypes`
   - Renamed `ColumnGenerator` to `Column`
   - Changed `ColumnGenerator` to the base class of column generators
   - Added `ColumnList` to specify custom generators for a list of columns
