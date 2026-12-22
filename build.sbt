lazy val root = (project in file("."))
  .aggregate(core, connectClientShaded)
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
    // Use the shaded Connect client jar (see connectClientShaded) rather than a project
    // dependency: a dependsOn would put the unshaded classes and the raw
    // spark-connect-client-jvm on the classpath, which clashes with spark-sql on 3.5.
    Compile / unmanagedJars += Attributed.blank((connectClientShaded / assembly).value),
    // connectClientShaded is not published, so ship its classes inside our jar.
    Compile / packageBin / mappings ++= {
      val shadedJar = (connectClientShaded / assembly).value
      val dir = target.value / "connect-client-shaded-classes"
      IO.delete(dir)
      IO.unzip(shadedJar, dir).toSeq
        .map(f => f -> IO.relativize(dir, f).get)
        .filterNot(_._2 == "META-INF/MANIFEST.MF")
    },
// Disabled for now because we are not upgrading & it doesn't play nice with Scala 2.12 & 2.13 at the same time.
//    addCompilerPlugin(scalafixSemanticdb),
     libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core"        % sparkVersion.value,
      "org.apache.spark" %% "spark-streaming"   % sparkVersion.value,
      "org.apache.spark" %% "spark-sql"         % sparkVersion.value,
      "org.apache.spark" %% "spark-hive"        % sparkVersion.value,
      "org.apache.spark" %% "spark-catalyst"    % sparkVersion.value,
      "org.apache.spark" %% "spark-mllib"       % sparkVersion.value,
      // Spark Connect server (starts the gRPC service).
      "org.apache.spark" %% "spark-connect"     % sparkVersion.value
      // Don't pin Spark's own dependencies (netty, zstd, ...) here: Maven prefers
      // our direct dependency over Spark's, so users would get the wrong version.
    ) ++ commonDependencies ++
      {
        // Client dep only for 4.0+ where the unified SparkSession API
        // avoids classpath conflicts with spark-sql. On Spark 3.5.x the
        // client lives in the shaded connectClientShaded jar.
        if (sparkVersion.value >= "4.0.0") {
          Seq(
            "org.apache.spark" %% "spark-sql-api"            % sparkVersion.value,
            "org.apache.spark" %% "spark-connect-client-jvm" % sparkVersion.value
          )
        } else {
          Seq()
        }
      }
  )

// Shaded Spark Connect client sub-project.
// Relocates org.apache.spark.sql.** from spark-connect-client-jvm so it can
// coexist with spark-sql on the same classpath. This is needed for Spark 3.5
// where both JARs define org.apache.spark.sql.SparkSession.
// core consumes the assembly jar directly. Don't set exportJars or make
// packageBin the assembly here: assembly reads this project's exported
// products, so that wiring makes assembly depend on itself.
lazy val connectClientShaded = (project in file("connect-client-shaded"))
  .settings(
    name := "spark-testing-connect-shaded",
    commonSettings,
    noPublishSettings,
    // Relocate everything the Connect client brings that could clash with the
    // classic Spark jars core runs with: the client SparkSession and sql-api
    // types, the Connect protos (also in the spark-connect server jar, built
    // against a different grpc relocation) and the client's bundled grpc/guava.
    assembly / assemblyShadeRules := Seq(
      ShadeRule.rename("org.apache.spark.sql.**" ->
        "com.holdenkarau.spark.testing.connect.shaded.@1").inAll,
      ShadeRule.rename("org.apache.spark.connect.**" ->
        "com.holdenkarau.spark.testing.connect.shadedproto.@1").inAll,
      ShadeRule.rename("org.sparkproject.**" ->
        "com.holdenkarau.spark.testing.connect.shadeddeps.@1").inAll
    ),
    // Only keep the bridge and the relocated classes. Everything else the
    // client needs (spark-common-utils, jackson, ...) is already on core's
    // classpath at the same Spark version, and core ships this jar's contents,
    // so unrelocated copies would leak onto users' classpaths.
    assembly / assemblyMergeStrategy := {
      case PathList("com", "holdenkarau", _*) => MergeStrategy.first
      // grpc finds its (relocated) channel and name resolver providers with a ServiceLoader.
      case PathList("META-INF", "services", name)
          if name.startsWith("com.holdenkarau.spark.testing.connect.") =>
        MergeStrategy.filterDistinctLines
      case _ => MergeStrategy.discard
    },
    assembly / assemblyOption := (assembly / assemblyOption).value
      .withIncludeScala(false),
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-connect-client-jvm" % sparkVersion.value
    ),
    test / skip := true
  )

val commonSettings = Seq(
  organization := "com.holdenkarau",
  organizationName := "Holden Karau",
  organizationHomepage := Some(url("http://www.holdenkarau.com")),
  publishMavenStyle := true,
  evictionErrorLevel := Level.Info,
  sparkVersion := System.getProperty("sparkVersion", defaultSparkVersion),
  sparkTestingVersion := "3.1.0",
  isSnapshot := sparkTestingVersion.value.contains("SNAPSHOT"),
  version := sparkVersion.value + "_" + sparkTestingVersion.value,
  scalaVersion := {
    if (sparkVersion.value >= "4.2.0") {
      "2.13.18"
    } else if (sparkVersion.value >= "4.1.0") {
      "2.13.17"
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
  "org.scalatestplus" %% "scalacheck-1-15" % "3.2.3.0",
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
