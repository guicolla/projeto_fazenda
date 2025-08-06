package utils

import org.apache.spark.sql.SparkSession
import io.delta.sql.DeltaSparkSessionExtension

object SparkSessionBuilder {
  def buildSession(appName: String): SparkSession = {
    SparkSession.builder()
      .appName(appName)
      .master(sys.env.getOrElse("SPARK_MASTER", "local[*]"))
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
      .config("spark.databricks.delta.vacuum.parallelDelete.enabled", "true")
      .config("spark.databricks.delta.optimizeWrite.enabled", "true")
      .config("spark.databricks.delta.autoCompact.enabled", "true")
      .config("spark.sql.warehouse.dir", "/data/warehouse")
      .config("spark.sql.shuffle.partitions", "200")
      .getOrCreate()
  }
}