import org.typelevel.scalacoptions.ScalacOptions
import org.typelevel.sbt.tpolecat.{CiMode, DevMode, ReleaseMode, VerboseMode}

ThisBuild / tpolecatDefaultOptionsMode := DevMode

ThisBuild / scalaVersion := "3.4.2"
ThisBuild / fork := true

ThisBuild / resolvers ++= Seq(
  "nexus-releases" at "https://nexus.redplanetlabs.com/repository/maven-public-releases",
  "clojars" at "https://repo.clojars.org/"
)

val ceVersion = "3.5.4"

val fs2Version = "3.13.0"

val floggerVersion = "2.0.0-SNAPSHOT"
val awry = "net.gfxmonk" %% "awry" % "0.1.0-SNAPSHOT"

val logbackClassic = "ch.qos.logback" % "logback-classic" % "1.5.6"

val commonSettings = Seq(
  testFrameworks += new TestFramework("weaver.framework.CatsEffect"),
  libraryDependencies ++= (
    Seq(
      "net.gfxmonk" %% "flogger-cats" % floggerVersion,
    )
    ++ Seq("circe-core", "circe-generic", "circe-parser").map("io.circe" %% _ % "0.14.1")

    // test
    ++ (
      Seq("weaver-cats", "weaver-scalacheck").map("org.typelevel" %% _ % "0.13.0")
      ++ Seq(
        "net.gfxmonk" %% "flogger-weaver" % floggerVersion,
        logbackClassic,
        "net.gfxmonk" %% "auditspec" % "0.3.1",
      )
    ).map(_ % Test)
  )
)

lazy val pb = (project in file("protobuf"))
  .settings(
    name := "corama-pb",
    scalacOptions += "-nowarn", // protobuf compiler generates a bunch of warnings
    scalapbCodeGeneratorOptions += CodeGeneratorOption.Fs2Grpc,
    libraryDependencies ++= Seq(
      "com.thesamet.scalapb" %% "scalapb-runtime" % scalapb.compiler.Version.scalapbVersion % "protobuf",
    )
  ).enablePlugins(
    Fs2Grpc
  )

lazy val core = (project in file("core")).settings(
  name := "corama-core",
  commonSettings,
  libraryDependencies ++= Seq(
    "org.typelevel" %% "cats-effect" % ceVersion,
    "co.fs2" %% "fs2-core" % fs2Version,
    "co.fs2" %% "fs2-io" % fs2Version,
    "org.tpolecat" %% "sourcepos" % "1.2.0",
    "dev.zio" %% "izumi-reflect" % "3.0.9",
  ),
).dependsOn(pb)

lazy val server = (project in file("server")).settings(
  name := "corama-server",
  commonSettings,
  libraryDependencies ++= Seq(
    "org.rocksdb" % "rocksdbjni" % "9.3.1",
    "com.lihaoyi" %% "os-lib" % "0.11.4",
    "org.typelevel" %% "cats-effect-testkit" % ceVersion % Test,
    "io.grpc" % "grpc-netty-shaded" % scalapb.compiler.Version.grpcJavaVersion,
    "com.github.cb372" %% "cats-retry" % "4.0.0",
  ) ++ List("ratis-grpc", "ratis-server", "ratis-metrics-default").map { component =>
    "org.apache.ratis" % component % "3.3.1"
  },
).dependsOn(
  core % "compile->compile;test->test",
  pb, client)

lazy val it = (project in file("integration")).settings(
  name := "corama-integration-tests",
  commonSettings,
).dependsOn(
  server % "compile->compile;test->test",
)


lazy val client = (project in file("client")).settings(
  name := "corama-client",
  commonSettings,
  libraryDependencies ++= Seq(
    awry,
    "io.grpc" % "grpc-netty-shaded" % scalapb.compiler.Version.grpcJavaVersion,
    "com.github.cb372" %% "cats-retry" % "4.0.0",
  ),
).dependsOn(core, pb)

lazy val rama = (project in file("rama")).settings(
  name := "corama-rama",
  commonSettings,
  libraryDependencies ++= Seq(
    // exclude log4j's slf4j provider so slf4j routes to logback (rama brings both)
    "com.rpl" % "rama" % "1.9.0" /*% Provided*/ exclude ("org.apache.logging.log4j", "log4j-slf4j2-impl"),
  ),
  
  // grpc depends on *-android version, but rama requires *-jre
  // (symptoms of mismatch: failure to load com.google.common.io.MoreFiles)
  dependencyOverrides += "com.google.guava" % "guava" % "32.1.3-jre",
).dependsOn(core)

lazy val example = (project in file("example")).settings(
  commonSettings,
  Compile / mainClass := Some("example.Example"),
  libraryDependencies ++= Seq(
    "org.slf4j" % "jul-to-slf4j" % "2.0.20",
  ),
  dependencyOverrides += "com.google.guava" % "guava" % "32.1.3-jre",
).dependsOn(core, rama, server)

lazy val root = (project in file(".")).settings(
  name := "root",
  addCommandAlias("itTest", "it/test"),
  addCommandAlias("itTestOnly", "it/testOnly"),
  addCommandAlias("compileAll", "; compile; Test/compile; it/Test/compile"),
).aggregate(core, server, rama, example)
