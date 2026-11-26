ThisBuild / organization := "com.example.spark"
ThisBuild / version := "0.2.0"
ThisBuild / scalaVersion := "2.12.15"

val sparkVersion = sys.props.getOrElse("spark.version", "3.3.2")

lazy val root = (project in file("."))
  .settings(
    name := "spark-fixedwidth",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql"  % sparkVersion % Provided,
      "org.apache.spark" %% "spark-core" % sparkVersion % Provided
    ),
    Compile / scalacOptions ++= Seq(
      "-deprecation", "-feature", "-unchecked"
    )
  )
