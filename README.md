![build status](https://github.com/holdenk/spark-testing-base/actions/workflows/github-actions-basic.yml/badge.svg?branch=main)


# spark-testing-base

Base classes to use when writing tests with Spark.

## Why?

You've written an awesome program in Spark and now its time to write some tests. Only you find yourself writing the code to setup and tear down local mode Spark in between each suite and you say to your self:
This is not my beautiful code.

## How?

So you include com.holdenkarau.spark-testing-base [spark_version]_[spark_testing_base_version] (in this case 3.1.2) and extend one of the classes and write some simple tests instead.  For example to include this in a project using any Spark 4.1.x release:

```scala
"com.holdenkarau" %% "spark-testing-base" % "4.1.0_3.1.2" % "test"
```

or

```
<dependency>
	<groupId>com.holdenkarau</groupId>
	<artifactId>spark-testing-base_2.13</artifactId>
	<version>4.1.0_3.1.2</version>
	<scope>test</scope>
</dependency>
```

Starting with 3.1.2 we only publish against the first release of each Spark minor version (3.5.0, 4.0.0, 4.1.0, 4.2.0 and 4.3.0), so use the `.0` version matching your Spark minor version and keep your own dependency on the Spark point release you want.

How to use it inside your code? have a look at the [wiki](https://github.com/holdenk/spark-testing-base/wiki) page.

The [Maven repositories page for spark-testing-base](https://mvnrepository.com/artifact/com.holdenkarau) lists the releases available.

The Python package of spark-testing-base is available via:
* PyPI: https://pypi.org/project/spark-testing-base/, e.g. `pip install spark-testing-base`
* Conda: https://anaconda.org/conda-forge/spark-testing-base, e.g. `conda install -c conda-forge spark-testing-base`

## Comparing DataFrames

`DataFrameSuiteBase` (Scala/Java) and `SQLTestCase` (Python) provide DataFrame equality assertions
with optional tolerances and options similar to PySpark's `assertDataFrameEqual`:

```scala
class MyTest extends AnyFunSuite with DataFrameSuiteBase {
  test("results match") {
    assertDataFrameEquals(expected, result)          // exact, rows in order
    assertDataFrameNoOrderEquals(expected, result)   // exact, any row order
    assertDataFrameEquals(expected, result, DataFrameEqualityOptions(
      tol = 1e-8, rtol = 1e-5, checkRowOrder = false, ignoreNullable = true))
  }
}
```

```python
class MyTest(SQLTestCase):
    def test_results_match(self):
        self.assertDataFrameEqual(expected, result, rtol=1e-5, atol=1e-8,
                                  checkRowOrder=False, ignoreNullable=True)
```

Two finite floating point (or decimal) values are equal when
`|expected - actual| <= tol + rtol * |expected|`. NaN is only equal to NaN and an infinity is only
equal to an infinity of the same sign, whatever the tolerances. Tolerances apply inside structs,
arrays and maps too.

## Minimum Memory Requirements and OOMs

The default SBT testing java options are too small to support running many of the tests due to the need to launch Spark in local mode. To increase the amount of memory in a build.sbt file you can add:

```scala
Test / fork := true
javaOptions ++= Seq("-Xms8G", "-Xmx8G")
```

If using surefire you can add:

```
<argLine>-Xmx2048m</argLine>
```

Note: the specific memory values are examples only (and the values used to run spark-testing-base's own tests).

## Special considerations

Make sure to disable parallel execution.

In sbt you can add:

```scala
Test / parallelExecution := false
```

In surefire make sure that forkCount is set to 1 and reuseForks is true.

If your testing Spark SQL CodeGen make sure to set SPARK_TESTING=true

### Codegen tests and Running Spark Testing Base's own tests

If you are testing codegen it's important to have SPARK_TESTING set to yes, as we do in our github actions.

`SPARK_TESTING=yes ./build/sbt clean +compile +test -DsparkVersion=$SPARK_VERSION`

## Where is this from?

Some of this code is a stripped down version of the test suite bases that are in Apache Spark but are not accessible. Other parts are also inspired by sscheck (scalacheck generators for Spark).

Other parts of this are implemented on top of the test suite bases to make your life even easier.

## How do I build this?

This project is built with sbt.

## What are some other options?

While we hope you choose our library, https://github.com/juanrh/sscheck , https://github.com/hammerlab/spark-tests , https://github.com/wdm0006/DummyRDD , and more https://www.google.com/search?q=python+spark+testing+libraries exist as options.

## [Release Notes](RELEASE_NOTES.md)

The minimum supported Spark version is 3.5. JDK17 is supported for Spark 3.5+ and is required for Spark 4.

## Security Disclosure e-mails

Have you found a security concern? Please let us know

See https://github.com/holdenk/spark-testing-base/blob/main/SECURITY.md
