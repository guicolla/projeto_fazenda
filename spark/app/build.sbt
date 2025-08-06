name := "rural-analytics-medallion"
version := "1.0"
scalaVersion := "2.12.17"

val sparkVersion = "3.5.0"
val deltaVersion = "3.0.0"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion % "provided",
  "org.apache.spark" %% "spark-sql" % sparkVersion % "provided",
  "io.delta" %% "delta-spark" % deltaVersion % "provided",
  "org.postgresql" % "postgresql" % "42.6.0",
  "com.typesafe" % "config" % "1.4.2",
  "org.scalatest" %% "scalatest" % "3.2.17" % Test
)

// Configurações básicas para package
Compile / packageBin / packageOptions += Package.ManifestAttributes(
  "Main-Class" -> "pipeline.Main"
)

// Excluir dependências provided do JAR final
Compile / packageBin / mappings := {
  val oldMappings = (Compile / packageBin / mappings).value
  oldMappings.filter { case (file, path) =>
    !path.contains("spark-") && !path.contains("delta-")
  }
}