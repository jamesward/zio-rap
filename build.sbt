name := "zio-rap"

organization := "com.jamesward"

description := "Reactive Agent Protocol (RAP) for ZIO: tool servers, runtime clients and protocol models"

homepage := Some(uri("https://github.com/jamesward/zio-rap"))

licenses := List("Apache-2.0" -> uri("https://www.apache.org/licenses/LICENSE-2.0"))

developers := List(
  Developer("jamesward", "James Ward", "james@jamesward.com", uri("https://github.com/jamesward"))
)

versionScheme := Some("semver-spec")

scalaVersion := "3.9.0"

scalacOptions ++= Seq(
  "-language:strictEquality",
  "-deprecation",
  "-Werror",
)

libraryDependencies ++= Seq(
  "dev.zio" %% "zio"                   % "2.1.27",
  "dev.zio" %% "zio-streams"           % "2.1.27",
  "dev.zio" %% "zio-http"              % "3.12.0",
  "dev.zio" %% "zio-json"              % "1.1.3",
  "dev.zio" %% "zio-schema"            % "1.9.2",
  "dev.zio" %% "zio-schema-derivation" % "1.9.2",
  "dev.zio" %% "zio-schema-json"       % "1.9.2",
  "dev.zio" %% "zio-test"              % "2.1.27" % Test,
  "dev.zio" %% "zio-test-sbt"          % "2.1.27" % Test,
)

fork := true

Test / mainClass := Some("AppTest")

skillsJarsOutputDir := Some(file(".kiro/skills"))

libraryDependencies += "com.jamesward" % "skills" % "0.0.32" % Skills
