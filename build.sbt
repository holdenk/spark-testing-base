lazy val root = (project in file("."))
  .aggregate(core)
  .settings(noPublishSettings, commonSettings)

//tag::sparkVersion[]
val sparkVersion = settingKey[String]("Spark version")
//end::sparkVersion[]
// Used when no -DsparkVersion is given, the oldest Spark version we support.
val defaultSparkVersion = "3.5.10"
val sparkTestingVersion = settingKey[String]("Spark testing base version without Spark version part")

def specialOptions = {
  // Java 8 has no modules, and refuses to start with --add-opens.
  if (scala.util.Properties.isJavaAtLeast("9")) {
    Seq(
      "base/java.lang", "base/java.lang.invoke", "base/java.lang.reflect", "base/java.io", "base/java.net", "base/java.nio",
      "base/java.util", "base/java.util.concurrent", "base/java.util.concurrent.atomic",
      "base/sun.nio.ch", "base/sun.nio.cs", "base/sun.security.action",
      "base/sun.util.calendar", "security.jgss/sun.security.krb5",
    ).map("--add-opens=java." + _ + "=ALL-UNNAMED")
  } else {
    Seq()
  }
}


ThisBuild / libraryDependencySchemes ++= Seq(
  "org.scala-lang.modules" %% "scala-xml" % VersionScheme.Always
)

// Disabled for now because we are not upgrading & it doesn't play nice with Scala 2.12 & 2.13 at the same time.
//scalafixDependencies in ThisBuild +=
//  "com.holdenkarau" %% "spark-scalafix-rules" % "0.1.1-2.4.8"

lazy val core = (project in file("core"))
  .settings(
    name := "spark-testing-base",
    commonSettings,
    publishSettings,
    coreSources,
    coreTestSources,
// Disabled for now because we are not upgrading & it doesn't play nice with Scala 2.12 & 2.13 at the same time.
//    addCompilerPlugin(scalafixSemanticdb),
     libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core"        % sparkVersion.value,
      "org.apache.spark" %% "spark-streaming"   % sparkVersion.value,
      "org.apache.spark" %% "spark-sql"         % sparkVersion.value,
      "org.apache.spark" %% "spark-hive"        % sparkVersion.value,
      "org.apache.spark" %% "spark-catalyst"    % sparkVersion.value,
      "org.apache.spark" %% "spark-mllib"       % sparkVersion.value
      // Don't pin Spark's own dependencies (netty, zstd, ...) here: Maven prefers
      // our direct dependency over Spark's, so users would get the wrong version.
    ) ++ commonDependencies ++
      {
        if (sparkVersion.value >= "4.0.0") {
          Seq(
            "org.apache.spark" %% "spark-sql-api" % sparkVersion.value
          )
        } else {
          Seq()
        }
      }
  )

val commonSettings = Seq(
  organization := "com.holdenkarau",
  organizationName := "Holden Karau",
  organizationHomepage := Some(url("http://www.holdenkarau.com")),
  publishMavenStyle := true,
  evictionErrorLevel := Level.Info,
  sparkVersion := System.getProperty("sparkVersion", defaultSparkVersion),
  sparkTestingVersion := "3.1.1",
  isSnapshot := sparkTestingVersion.value.contains("SNAPSHOT"),
  version := sparkVersion.value + "_" + sparkTestingVersion.value,
  scalaVersion := {
    // sbt requires this to be at least the scala-library version we depend on. Spark 4.1.2+
    // is built with 2.13.17 but its jackson-module-scala (2.21) needs 2.13.18.
    if (Set("4.1.0", "4.1.1").contains(sparkVersion.value)) {
      "2.13.17"
    } else if (sparkVersion.value >= "4.1.0") {
      "2.13.18"
    } else if (sparkVersion.value >= "4.0.0") {
      "2.13.16"
    } else {
      "2.12.15"
    }
  },
  //tag::dynamicScalaVersion[]
  crossScalaVersions := {
    if (sparkVersion.value >= "4.0.0") {
      // Spark 4 is Scala 2.13 only, so there is nothing to cross build (until Scala 3 support comes).
      // This must still list scalaVersion, an empty Seq makes `+compile` / `+test` do nothing.
      Seq(scalaVersion.value)
    } else {
      Seq("2.12.15", "2.13.16")
    }
  },
  //end::dynamicScalaVersion[]
  scalacOptions ++= Seq("-deprecation", "-unchecked", "-Yrangepos"),
  javacOptions ++= {
    if (sparkVersion.value >= "4.0.0") {
      Seq("-source", "17", "-target", "17")
    } else {
      Seq("-source", "1.8", "-target", "1.8")
    }
  },
  javaOptions ++= Seq("-Xms8G", "-Xmx8G"),

  coverageHighlighting := true,

  Test / javaOptions ++= specialOptions,

  Test / parallelExecution := false,
  fork := true,

  Compile / scalastyleSources ++= (Compile / unmanagedSourceDirectories).value,
  Test / scalastyleSources ++= (Test / unmanagedSourceDirectories).value,

  // Everything we need is on Maven Central, mavenLocal is for testing local Spark builds.
  resolvers += Resolver.mavenLocal
)

// Sources shared by every Spark version live in the default src/{main,test}/{scala,java}
// directories, version specific code is added on top of them.
//tag::dynamicCodeSelection[]
val coreSources = Compile / unmanagedSourceDirectories ++= {
  val base = (Compile / sourceDirectory).value
  Seq(
    (sparkVersion.value >= "4.1.0") -> "4.1/scala",
    (sparkVersion.value < "4.1.0") -> "pre-4.1/scala",
    (sparkVersion.value >= "4.0.0") -> "4.0/scala"
  ).collect { case (true, dir) => base / dir }
}
//end::dynamicCodeSelection[]

val coreTestSources = Test / unmanagedSourceDirectories ++= {
  val base = (Test / sourceDirectory).value
  Seq(
    (sparkVersion.value >= "4.0.0") -> "4.0/scala",
    (sparkVersion.value < "4.0.0") -> "pre-4.0/scala"
  ).collect { case (true, dir) => base / dir }
}

// additional libraries
lazy val commonDependencies = Seq(
  "org.scalatest" %% "scalatest" % "3.2.19",
  "org.scalatestplus" %% "scalacheck-1-15" % "3.2.11.0",
  "org.scalatestplus" %% "junit-4-13" % "3.2.19.1",
  "org.scalacheck" %% "scalacheck" % "1.19.0",
  "junit" % "junit" % "4.13.2",
  "com.github.sbt" % "junit-interface" % "0.13.3" % "test->default")

// publish settings
lazy val publishSettings = Seq(
  pomIncludeRepository := { _ => false },

  publishTo := {
    if (isSnapshot.value) Some(Resolver.sonatypeCentralSnapshots)
    else localStaging.value
  },

  licenses := Seq("Apache License 2.0" -> url("http://www.apache.org/licenses/LICENSE-2.0.html")),

  homepage := Some(url("https://github.com/holdenk/spark-testing-base")),

  scmInfo := Some(ScmInfo(
    url("https://github.com/holdenk/spark-testing-base.git"),
    "scm:git@github.com:holdenk/spark-testing-base.git"
  )),

  developers := List(
    Developer("holdenk", "Holden Karau", "holden@pigscanfly.ca", url("http://www.holdenkarau.com"))
  ),

  credentials ++= Seq(
    ".sbtcredentials",
    ".sbt_staging_credentials",
    ".sparkcredentials").map(
    n => Path.userHome / ".ivy2" / n)
  .filter(_.exists)
  .map(Credentials(_))
)

lazy val noPublishSettings = {
  publish / skip := true
}
