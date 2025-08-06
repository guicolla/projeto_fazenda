package pipeline

import org.apache.spark.sql.{SparkSession, SaveMode}
import org.apache.spark.sql.functions._
import io.delta.tables._
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import config.AppConfig

object BronzeLayer {
  
  def extractFromPostgres(spark: SparkSession, config: AppConfig): Unit = {
    import spark.implicits._
    
    val currentTimestamp = LocalDateTime.now()
    val processDate = currentTimestamp.format(DateTimeFormatter.ISO_DATE)
    
    // Configuração JDBC
    val jdbcConfig = Map(
      "url" -> config.jdbcUrl,
      "user" -> config.dbUser,
      "password" -> config.dbPassword,
      "driver" -> "org.postgresql.Driver"
    )
    
    // Extração de Produtores
    println("Extraindo produtores...")
    extractTable(spark, jdbcConfig, "produtores", s"${config.bronzePath}/produtores", 
                currentTimestamp, processDate, partitionColumns = Seq.empty)
    
    // Extração de Fazendas com particionamento
    println("Extraindo fazendas...")
    extractTable(spark, jdbcConfig, "fazendas", s"${config.bronzePath}/fazendas", 
                currentTimestamp, processDate, partitionColumns = Seq("estado"))
    
    // Extração de Safras com particionamento
    println("Extraindo safras...")
    extractTable(spark, jdbcConfig, "safras", s"${config.bronzePath}/safras", 
                currentTimestamp, processDate, partitionColumns = Seq("ano"))
    
    // Extração de Culturas
    println("Extraindo culturas...")
    extractTable(spark, jdbcConfig, "culturas", s"${config.bronzePath}/culturas", 
                currentTimestamp, processDate, partitionColumns = Seq.empty)
    
    // Compactar arquivos pequenos
    optimizeDeltaTables(spark, config)
  }
  
  def extractTable(
    spark: SparkSession,
    jdbcConfig: Map[String, String],
    tableName: String,
    targetPath: String,
    currentTimestamp: LocalDateTime,
    processDate: String,
    partitionColumns: Seq[String]
  ): Unit = {
    import spark.implicits._
    
    val df = spark.read
      .format("jdbc")
      .options(jdbcConfig)
      .option("dbtable", tableName)
      .load()
      .withColumn("extraction_timestamp", lit(currentTimestamp.toString))
      .withColumn("process_date", lit(processDate))
    
    val writer = df.write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
    
    if (partitionColumns.nonEmpty) {
      writer.partitionBy(partitionColumns: _*).save(targetPath)
    } else {
      writer.save(targetPath)
    }
    
    println(s"Tabela $tableName extraída com sucesso. Total de registros: ${df.count()}")
  }
  
  def extractSingleTable(args: Array[String]): Unit = {
    if (args.length < 1) {
      throw new IllegalArgumentException("Nome da tabela é obrigatório")
    }
    
    val tableName = args(0)
    val spark = utils.SparkSessionBuilder.buildSession(s"Bronze Layer - $tableName")
    val config = AppConfig.load()
    
    import spark.implicits._
    
    val currentTimestamp = LocalDateTime.now()
    val processDate = currentTimestamp.format(DateTimeFormatter.ISO_DATE)
    
    val jdbcConfig = Map(
      "url" -> config.jdbcUrl,
      "user" -> config.dbUser,
      "password" -> config.dbPassword,
      "driver" -> "org.postgresql.Driver"
    )
    
    val partitionColumns = tableName match {
      case "fazendas" => Seq("estado")
      case "safras" => Seq("ano")
      case _ => Seq.empty
    }
    
    extractTable(spark, jdbcConfig, tableName, s"${config.bronzePath}/$tableName", 
                currentTimestamp, processDate, partitionColumns)
    
    spark.stop()
  }
  
  private def optimizeDeltaTables(spark: SparkSession, config: AppConfig): Unit = {
    val tables = Seq("produtores", "fazendas", "safras", "culturas")
    
    tables.foreach { table =>
      try {
        val path = s"${config.bronzePath}/$table"
        if (DeltaTable.isDeltaTable(spark, path)) {
          println(s"Otimizando tabela bronze/$table...")
          val deltaTable = DeltaTable.forPath(spark, path)
          deltaTable.optimize().executeCompaction()
        }
      } catch {
        case e: Exception => 
          println(s"Erro ao otimizar tabela $table: ${e.getMessage}")
      }
    }
  }
  
  def main(args: Array[String]): Unit = {
    extractSingleTable(args)
  }
}