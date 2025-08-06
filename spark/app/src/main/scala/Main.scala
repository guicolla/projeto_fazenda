package com.rural.analytics

import pipeline.{BronzeLayer, SilverLayer, GoldLayer}
import utils.SparkSessionBuilder
import config.AppConfig
import io.delta.tables.DeltaTable
import org.apache.spark.sql.SparkSession

object Main extends App {
  
  val spark = SparkSessionBuilder.buildSession("Rural Analytics Medallion")
  val config = AppConfig.load()
  
  try {
    println("=== Iniciando Pipeline Medallion ===")
    
    // Bronze Layer
    println("\n[1/3] Executando Bronze Layer...")
    val bronzeStart = System.currentTimeMillis()
    BronzeLayer.extractFromPostgres(spark, config)
    println(s"Bronze Layer concluído em ${(System.currentTimeMillis() - bronzeStart) / 1000}s")
    
    // Silver Layer
    println("\n[2/3] Executando Silver Layer...")
    val silverStart = System.currentTimeMillis()
    SilverLayer.processProdutores(spark)
    SilverLayer.processFazendas(spark)
    SilverLayer.processCulturasPorSafra(spark)
    println(s"Silver Layer concluído em ${(System.currentTimeMillis() - silverStart) / 1000}s")
    
    // Gold Layer
    println("\n[3/3] Executando Gold Layer...")
    val goldStart = System.currentTimeMillis()
    GoldLayer.calculateDashboardMetrics(spark)
    println(s"Gold Layer concluído em ${(System.currentTimeMillis() - goldStart) / 1000}s")
    
    // Exibir estatísticas
    displayPipelineStats(spark)
    
    println("\n=== Pipeline Medallion Concluído com Sucesso! ===")
    
  } catch {
    case e: Exception =>
      println(s"Erro no pipeline: ${e.getMessage}")
      e.printStackTrace()
      System.exit(1)
  } finally {
    spark.stop()
  }
  
  def displayPipelineStats(spark: SparkSession): Unit = {
    println("\n=== Estatísticas do Pipeline ===")
    
    val tables = Map(
      "Bronze - Produtores" -> "/data/bronze/produtores",
      "Bronze - Fazendas" -> "/data/bronze/fazendas",
      "Silver - Fazendas Enriquecidas" -> "/data/silver/fazendas_enriquecidas",
      "Gold - Métricas Dashboard" -> "/data/gold/metricas_dashboard"
    )
    
    tables.foreach { case (name, path) =>
      try {
        if (DeltaTable.isDeltaTable(spark, path)) {
          val count = spark.read.format("delta").load(path).count()
          val history = DeltaTable.forPath(spark, path).history(1).select("version", "timestamp").collect()
          if (history.nonEmpty) {
            println(s"$name: $count registros | Versão: ${history(0)(0)} | Última atualização: ${history(0)(1)}")
          } else {
            println(s"$name: $count registros")
          }
        }
      } catch {
        case e: Exception => println(s"$name: Erro ao ler tabela - ${e.getMessage}")
      }
    }
  }
}