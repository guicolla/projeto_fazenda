package pipeline

import org.apache.spark.sql.{SparkSession, DataFrame, Column, SaveMode}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import io.delta.tables._
import config.AppConfig

object GoldLayer {

  def calculateDashboardMetrics(spark: SparkSession): Unit = {
    import spark.implicits._
    
    val config = AppConfig.load()
    val fazendas = spark.read.format("delta").load(s"${config.silverPath}/fazendas_enriquecidas")
    val culturasPorSafra = spark.read.format("delta").load(s"${config.silverPath}/culturas_por_safra")
    
    val processDate = current_date()
    
    // 1. Métricas Gerais do Dashboard
    calculateGeneralMetrics(spark, fazendas, config, processDate)
    
    // 2. Distribuição por Estado
    calculateStateDistribution(spark, fazendas, config, processDate)
    
    // 3. Distribuição por Cultura
    calculateCultureDistribution(spark, culturasPorSafra, config, processDate)
    
    // 4. Uso do Solo Agregado
    calculateLandUsage(spark, fazendas, config, processDate)
    
    // 5. Tendências Temporais
    calculateTemporalTrends(spark, culturasPorSafra, config, processDate)
    
    // Otimizar tabelas Gold
    optimizeGoldTables(spark, config)
  }
  
  // 🆕 FUNÇÃO GENÉRICA PARA SALVAR NO POSTGRES (apenas 15 linhas!)
  private def saveToPostgres(df: DataFrame, tableName: String, config: AppConfig): Unit = {
    try {
      val jdbcConfig = Map(
        "url" -> config.jdbcUrl,
        "user" -> config.dbUser,
        "password" -> config.dbPassword,
        "driver" -> "org.postgresql.Driver"
      )
      
      df.drop("gold_timestamp", "metric_type")
        .write
        .format("jdbc")
        .options(jdbcConfig)
        .option("dbtable", tableName)
        .mode(SaveMode.Append)
        .save()
      
      println(s"✅ Dados salvos no PostgreSQL: $tableName")
    } catch {
      case e: Exception => println(s"❌ Erro PostgreSQL ($tableName): ${e.getMessage}")
    }
  }
  
  private def calculateGeneralMetrics(
    spark: SparkSession, 
    fazendas: DataFrame, 
    config: AppConfig,
    processDate: Column
  ): Unit = {
    import spark.implicits._
    
    println("🔵 INÍCIO calculateGeneralMetrics")
    
    val metricasGerais = fazendas
      .agg(
        countDistinct("id").as("total_fazendas"),
        sum("area_total").as("total_hectares"),
        sum("area_agricultavel").as("total_area_agricultavel"),
        sum("area_vegetacao").as("total_area_vegetacao"),
        avg("taxa_utilizacao_agricola").as("media_utilizacao_agricola"),
        avg("taxa_preservacao").as("media_preservacao"),
        countDistinct("produtor_id").as("total_produtores"),
        countDistinct("estado_limpo").as("total_estados")
      )
      .withColumn("metric_type", lit("GERAL"))
      .withColumn("process_date", processDate)
      .withColumn("gold_timestamp", current_timestamp())
    
    println("🔵 Salvando métricas gerais")
    metricasGerais.write
      .format("delta")
      .mode("append")
      .partitionBy("process_date")
      .save(s"${config.goldPath}/metricas_dashboard")
    
    // 🆕 SALVAR NO POSTGRES (apenas 1 linha!)
    saveToPostgres(metricasGerais, "metricas_dashboard", config)
    
    val totalFazendas = metricasGerais.select("total_fazendas").collect()(0).getLong(0)
    println(s"✅ Métricas gerais calculadas - Fazendas: $totalFazendas")
    
    println("📊 Resumo das métricas:")
    metricasGerais.select("total_fazendas", "total_hectares", "total_produtores").show(1, false)
  }
  
  private def calculateStateDistribution(
    spark: SparkSession, 
    fazendas: DataFrame, 
    config: AppConfig,
    processDate: Column
  ): Unit = {
    import spark.implicits._
    
    println("🔵 INÍCIO calculateStateDistribution")
    
    val distribuicaoPorEstado = fazendas
      .groupBy("estado_limpo", "regiao")
      .agg(
        count("id").as("quantidade_fazendas"),
        sum("area_total").as("area_total"),
        sum("area_agricultavel").as("area_agricultavel"),
        sum("area_vegetacao").as("area_vegetacao"),
        avg("taxa_utilizacao_agricola").as("media_utilizacao"),
        avg("taxa_preservacao").as("media_preservacao"),
        countDistinct("produtor_id").as("quantidade_produtores")
      )
      .withColumn("percentual_fazendas", 
        col("quantidade_fazendas") * 100.0 / sum("quantidade_fazendas").over(Window.partitionBy()))
      .withColumn("percentual_area", 
        col("area_total") * 100.0 / sum("area_total").over(Window.partitionBy()))
      .withColumn("process_date", processDate)
      .withColumn("gold_timestamp", current_timestamp())
    
    println("🔵 Salvando distribuição por estado")
    distribuicaoPorEstado.write
      .format("delta")
      .mode("overwrite")
      .partitionBy("estado_limpo")
      .save(s"${config.goldPath}/distribuicao_por_estado")
    
    // 🆕 SALVAR NO POSTGRES (apenas 1 linha!)
    saveToPostgres(distribuicaoPorEstado, "distribuicao_estados", config)
    
    val totalEstados = distribuicaoPorEstado.count()
    println(s"✅ Distribuição por estado calculada - Total de estados: $totalEstados")
    
    println("📊 Top 5 estados por área:")
    distribuicaoPorEstado
      .orderBy(col("area_total").desc)
      .select("estado_limpo", "regiao", "quantidade_fazendas", "area_total")
      .show(5, false)
  }
  
  private def calculateCultureDistribution(
    spark: SparkSession, 
    culturasPorSafra: DataFrame, 
    config: AppConfig,
    processDate: Column
  ): Unit = {
    import spark.implicits._
    
    println("🔵 INÍCIO calculateCultureDistribution")
    
    val totalRegistros = culturasPorSafra.count()
    println(s"🔵 Total de registros em culturasPorSafra: $totalRegistros")
    
    if (totalRegistros == 0) {
      println("🔵 Criando distribuição vazia")
      
      import org.apache.spark.sql.types._
      val emptySchema = StructType(Seq(
        StructField("tipo_cultura", StringType, false),
        StructField("area_total", DecimalType(20,2), false),
        StructField("total_plantios", LongType, false),
        StructField("area_media", DecimalType(20,2), false),
        StructField("estados_com_cultura", LongType, false),
        StructField("safras_com_cultura", LongType, false),
        StructField("percentual_area", DecimalType(10,2), false),
        StructField("ranking_area", IntegerType, false)
      ))
      
      val distribuicaoVazia = spark.createDataFrame(
        spark.sparkContext.emptyRDD[org.apache.spark.sql.Row],
        emptySchema
      )
      .withColumn("process_date", processDate)
      .withColumn("gold_timestamp", current_timestamp())
      
      distribuicaoVazia.write
        .format("delta")
        .mode("overwrite")
        .save(s"${config.goldPath}/distribuicao_por_cultura")
      
      println("🔵 Distribuição vazia criada, RETURN")
      return
    }
    
    println("🔵 Iniciando agregação")
    
    val distribuicaoPorCultura = culturasPorSafra
      .groupBy("tipo_cultura")
      .agg(
        sum("area_total_plantada").as("area_total"),
        sum("quantidade_plantios").as("total_plantios"),
        avg("area_media_plantio").as("area_media"),
        countDistinct("estado").as("estados_com_cultura"),
        countDistinct("ano_safra").as("safras_com_cultura")
      )
      .withColumn("percentual_area", 
        col("area_total") * 100.0 / sum("area_total").over(Window.partitionBy()))
      .withColumn("ranking_area", 
        rank().over(Window.orderBy(col("area_total").desc)))
      .withColumn("process_date", processDate)
      .withColumn("gold_timestamp", current_timestamp())
    
    println("🔵 Agregação concluída")
    
    println("🔵 Mostrando dados")
    distribuicaoPorCultura.show(5, false)
    
    println("🔵 Salvando dados")
    distribuicaoPorCultura.write
      .format("delta")
      .mode("overwrite")
      .partitionBy("tipo_cultura")
      .save(s"${config.goldPath}/distribuicao_por_cultura")
    
    // 🆕 SALVAR NO POSTGRES (apenas 1 linha!)
    saveToPostgres(distribuicaoPorCultura, "distribuicao_culturas", config)
    
    println("🔵 Dados salvos com sucesso")
    
    val totalCulturas = distribuicaoPorCultura.count()
    println(s"🔵 Total de culturas: $totalCulturas")
    
    if (totalCulturas > 0) {
      println("🔵 Mostrando top culturas")
      
      // ✅ ZERO .getDouble() ou .first() - só .show()
      distribuicaoPorCultura
        .orderBy(col("area_total").desc)
        .select("tipo_cultura", "area_total", "percentual_area")
        .show(5, false)
      
      println("🔵 Top culturas mostradas com sucesso")
    } else {
      println("🔵 Nenhuma cultura encontrada")
    }
    
    println("🔵 FIM calculateCultureDistribution")
  }
  
  private def calculateLandUsage(
    spark: SparkSession, 
    fazendas: DataFrame, 
    config: AppConfig,
    processDate: Column
  ): Unit = {
    import spark.implicits._
    
    println("🔵 INÍCIO calculateLandUsage")
    
    val usoSoloAgregado = fazendas
      .select(
        sum("area_agricultavel").as("total_agricultavel"),
        sum("area_vegetacao").as("total_vegetacao"),
        sum("area_total").as("total_geral")
      )
      .selectExpr(
        "stack(2, 'Área Agricultável', total_agricultavel, 'Área de Vegetação', total_vegetacao) as (tipo_uso, area)"
      )
      .withColumn("percentual", 
        col("area") * 100.0 / sum("area").over(Window.partitionBy()))
      .withColumn("process_date", processDate)
      .withColumn("gold_timestamp", current_timestamp())
    
    println("🔵 Salvando uso do solo")
    usoSoloAgregado.write
      .format("delta")
      .mode("overwrite")
      .save(s"${config.goldPath}/uso_solo_agregado")
    
    // 🆕 SALVAR NO POSTGRES (apenas 1 linha!)
    saveToPostgres(usoSoloAgregado, "uso_solo", config)
    
    println("📊 Uso do solo agregado:")
    usoSoloAgregado.show()
    
    println("✅ Uso do solo calculado")
  }
  
  private def calculateTemporalTrends(
    spark: SparkSession, 
    culturasPorSafra: DataFrame, 
    config: AppConfig,
    processDate: Column
  ): Unit = {
    import spark.implicits._
    
    println("🔵 INÍCIO calculateTemporalTrends")
    
    val tendenciasTemporais = culturasPorSafra
      .groupBy("ano_safra", "tipo_cultura")
      .agg(
        sum("area_total_plantada").as("area_total"),
        sum("quantidade_plantios").as("total_plantios")
      )
      .withColumn("crescimento_yoy", 
        (col("area_total") - lag("area_total", 1).over(
          Window.partitionBy("tipo_cultura").orderBy("ano_safra")
        )) / lag("area_total", 1).over(
          Window.partitionBy("tipo_cultura").orderBy("ano_safra")
        ) * 100
      )
      .withColumn("process_date", processDate)
      .withColumn("gold_timestamp", current_timestamp())
    
    println("🔵 Salvando tendências temporais")
    tendenciasTemporais.write
      .format("delta")
      .mode("overwrite")
      .partitionBy("ano_safra")
      .save(s"${config.goldPath}/tendencias_temporais")
    
    // 🆕 SALVAR NO POSTGRES (apenas 1 linha!)
    saveToPostgres(tendenciasTemporais, "tendencias_temporais", config)
    
    println("✅ Tendências temporais calculadas")
    
    println("📊 Exemplo de tendências:")
    tendenciasTemporais
      .filter(col("crescimento_yoy").isNotNull)
      .orderBy(col("ano_safra").desc, col("area_total").desc)
      .show(10, false)
  }
  
  private def optimizeGoldTables(spark: SparkSession, config: AppConfig): Unit = {
    println("🔵 INÍCIO optimizeGoldTables")
    
    val goldTables = Seq(
      s"${config.goldPath}/metricas_dashboard",
      s"${config.goldPath}/distribuicao_por_estado",
      s"${config.goldPath}/distribuicao_por_cultura",
      s"${config.goldPath}/uso_solo_agregado",
      s"${config.goldPath}/tendencias_temporais"
    )
    
    goldTables.foreach { tablePath =>
      try {
        if (DeltaTable.isDeltaTable(spark, tablePath)) {
          println(s"🔧 Otimizando tabela $tablePath...")
          val deltaTable = DeltaTable.forPath(spark, tablePath)
          
          deltaTable.optimize().executeCompaction()
          deltaTable.vacuum(168)
          
          println(s"✅ Tabela $tablePath otimizada")
        } else {
          println(s"⚠️ $tablePath não é uma tabela Delta")
        }
      } catch {
        case e: Exception => 
          println(s"❌ Erro ao otimizar tabela $tablePath: ${e.getMessage}")
      }
    }
    
    println("✅ Otimização de tabelas concluída")
  }
  
  def processMetrics(args: Array[String]): Unit = {
    println("🚀 INÍCIO Gold Layer processMetrics")
    
    if (args.length < 1) {
      throw new IllegalArgumentException("Tipo de métrica é obrigatório")
    }
    
    val metricType = args(0)
    println(s"🎯 Tipo de métrica: $metricType")
    
    val spark = utils.SparkSessionBuilder.buildSession(s"Gold Layer - $metricType")
    val config = AppConfig.load()
    
    try {
      metricType match {
        case "dashboard_metrics" => 
          println("📊 Executando dashboard_metrics")
          val fazendas = spark.read.format("delta").load(s"${config.silverPath}/fazendas_enriquecidas")
          calculateGeneralMetrics(spark, fazendas, config, current_date())
          
        case "distributions" =>
          println("📊 Executando distributions")
          val fazendas = spark.read.format("delta").load(s"${config.silverPath}/fazendas_enriquecidas")
          val culturas = spark.read.format("delta").load(s"${config.silverPath}/culturas_por_safra")
          
          println(s"🔍 Fazendas carregadas: ${fazendas.count()}")
          println(s"🔍 Culturas carregadas: ${culturas.count()}")
          
          calculateStateDistribution(spark, fazendas, config, current_date())
          calculateCultureDistribution(spark, culturas, config, current_date())
          
        case _ => 
          println("📊 Executando calculateDashboardMetrics completo")
          calculateDashboardMetrics(spark)
      }
      
      println("🎉 Gold Layer processMetrics concluído com sucesso!")
      
    } catch {
      case e: Exception =>
        println(s"💥 ERRO em Gold Layer processMetrics: ${e.getMessage}")
        e.printStackTrace()
        throw e
    } finally {
      spark.stop()
      println("🔌 Spark session encerrada")
    }
  }
  
  def main(args: Array[String]): Unit = {
    println("🌟 INÍCIO Gold Layer main")
    println(s"📋 Argumentos recebidos: ${args.mkString(", ")}")
    
    try {
      processMetrics(args)
      println("🏆 Gold Layer main concluído com SUCESSO!")
    } catch {
      case e: Exception =>
        println(s"💀 ERRO FATAL em Gold Layer main: ${e.getMessage}")
        e.printStackTrace()
        System.exit(1)
    }
  }
}