package quality

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import io.delta.tables.DeltaTable
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import scala.collection.mutable.ListBuffer
import config.AppConfig

case class QualityMetric(
  layer: String,
  table: String,
  metric: String,
  value: Double,
  status: String,
  timestamp: LocalDateTime,
  details: String
)

case class QualityReport(
  executionDate: String,
  overallStatus: String,
  totalChecks: Int,
  passedChecks: Int,
  failedChecks: Int,
  metrics: Seq[QualityMetric]
)

object DataQualityChecker {
  
  def main(args: Array[String]): Unit = {
    val spark = utils.SparkSessionBuilder.buildSession("Data Quality Checker")
    val config = AppConfig.load()
    
    import spark.implicits._
    
    val checkType = if (args.length > 0) args(0) else "full"
    val executionDate = LocalDateTime.now()
    
    val qualityReport = checkType match {
      case "bronze" => checkBronzeQuality(spark, config, executionDate)
      case "silver" => checkSilverQuality(spark, config, executionDate)
      case "gold" => checkGoldQuality(spark, config, executionDate)
      case "full" => checkFullPipeline(spark, config, executionDate)
      case _ => throw new IllegalArgumentException(s"Tipo de check inválido: $checkType")
    }
    
    // Salvar relatório
    saveQualityReport(spark, config, qualityReport)
    
    // Imprimir resumo
    printQualityReport(qualityReport)
    
    // Retornar código de saída baseado no status
    val exitCode = if (qualityReport.overallStatus == "PASSED") 0 else 1
    spark.stop()
    System.exit(exitCode)
  }
  
  def checkBronzeQuality(spark: SparkSession, config: AppConfig, executionDate: LocalDateTime): QualityReport = {
    import spark.implicits._
    val metrics = ListBuffer[QualityMetric]()
    
    // Verificar se tabelas Bronze existem e têm dados
    val bronzeTables = Map(
      "produtores" -> s"${config.bronzePath}/produtores",
      "fazendas" -> s"${config.bronzePath}/fazendas",
      "safras" -> s"${config.bronzePath}/safras",
      "culturas" -> s"${config.bronzePath}/culturas"
    )
    
    bronzeTables.foreach { case (tableName, path) =>
      try {
        if (DeltaTable.isDeltaTable(spark, path)) {
          val df = spark.read.format("delta").load(path)
          val count = df.count()
          
          metrics += QualityMetric(
            layer = "bronze",
            table = tableName,
            metric = "row_count",
            value = count.toDouble,
            status = if (count > 0) "PASSED" else "FAILED",
            timestamp = executionDate,
            details = s"Tabela contém $count registros"
          )
          
          // Verificar dados do dia
          if (df.columns.contains("extraction_timestamp")) {
            val todayCount = df
              .filter(col("process_date") === executionDate.format(DateTimeFormatter.ISO_DATE))
              .count()
            
            metrics += QualityMetric(
              layer = "bronze",
              table = tableName,
              metric = "daily_extraction",
              value = todayCount.toDouble,
              status = if (todayCount > 0) "PASSED" else "WARNING",
              timestamp = executionDate,
              details = s"$todayCount registros extraídos hoje"
            )
          }
          
          // Verificar nulls em campos obrigatórios
          val requiredFields = tableName match {
            case "produtores" => Seq("cpf_cnpj", "nome")
            case "fazendas" => Seq("nome", "cidade", "estado", "area_total")
            case "safras" => Seq("fazenda_id", "ano")
            case "culturas" => Seq("safra_id", "tipo_cultura", "area_plantada")
            case _ => Seq()
          }
          
          requiredFields.foreach { field =>
            if (df.columns.contains(field)) {
              val nullCount = df.filter(col(field).isNull).count()
              metrics += QualityMetric(
                layer = "bronze",
                table = tableName,
                metric = s"null_check_$field",
                value = nullCount.toDouble,
                status = if (nullCount == 0) "PASSED" else "WARNING",
                timestamp = executionDate,
                details = s"$nullCount registros com $field nulo"
              )
            }
          }
        } else {
          metrics += QualityMetric(
            layer = "bronze",
            table = tableName,
            metric = "table_exists",
            value = 0.0,
            status = "FAILED",
            timestamp = executionDate,
            details = "Tabela Delta não encontrada"
          )
        }
      } catch {
        case e: Exception =>
          metrics += QualityMetric(
            layer = "bronze",
            table = tableName,
            metric = "error",
            value = 0.0,
            status = "FAILED",
            timestamp = executionDate,
            details = s"Erro: ${e.getMessage}"
          )
      }
    }
    
    createReport(executionDate, metrics.toSeq)
  }
  
  def checkSilverQuality(spark: SparkSession, config: AppConfig, executionDate: LocalDateTime): QualityReport = {
    import spark.implicits._
    val metrics = ListBuffer[QualityMetric]()
    
    try {
      // Verificar integridade Bronze -> Silver
      val bronzeFazendas = spark.read.format("delta").load(s"${config.bronzePath}/fazendas")
      val silverFazendas = spark.read.format("delta").load(s"${config.silverPath}/fazendas_enriquecidas")
      
      val bronzeCount = bronzeFazendas.count()
      val silverCount = silverFazendas.count()
      val lossPercentage = if (bronzeCount > 0) ((bronzeCount - silverCount).toDouble / bronzeCount) * 100 else 0
      
      metrics += QualityMetric(
        layer = "silver",
        table = "fazendas_enriquecidas",
        metric = "data_loss_percentage",
        value = lossPercentage,
        status = if (lossPercentage < 10) "PASSED" else "FAILED",
        timestamp = executionDate,
        details = f"Perda de $lossPercentage%.2f%% dos dados (Bronze: $bronzeCount, Silver: $silverCount)"
      )
      
      // Verificar validações
      val invalidAreas = silverFazendas
        .filter(col("area_valid") === false)
        .count()
      
      metrics += QualityMetric(
        layer = "silver",
        table = "fazendas_enriquecidas",
        metric = "invalid_areas",
        value = invalidAreas.toDouble,
        status = if (invalidAreas == 0) "PASSED" else "WARNING",
        timestamp = executionDate,
        details = s"$invalidAreas fazendas com áreas inválidas"
      )
      
      // Verificar enriquecimento
      val noRegion = silverFazendas
        .filter(col("regiao").isNull || col("regiao") === "Desconhecida")
        .count()
      
      metrics += QualityMetric(
        layer = "silver",
        table = "fazendas_enriquecidas",
        metric = "enrichment_completeness",
        value = if (silverCount > 0) ((silverCount - noRegion).toDouble / silverCount) * 100 else 0,
        status = if (noRegion == 0) "PASSED" else "WARNING",
        timestamp = executionDate,
        details = s"$noRegion fazendas sem região definida"
      )
      
      // Verificar duplicatas
      val duplicates = silverFazendas
        .groupBy("id")
        .count()
        .filter(col("count") > 1)
        .count()
      
      metrics += QualityMetric(
        layer = "silver",
        table = "fazendas_enriquecidas",
        metric = "duplicate_check",
        value = duplicates.toDouble,
        status = if (duplicates == 0) "PASSED" else "FAILED",
        timestamp = executionDate,
        details = s"$duplicates IDs duplicados encontrados"
      )
      
      // Verificar culturas por safra
      if (DeltaTable.isDeltaTable(spark, s"${config.silverPath}/culturas_por_safra")) {
        val culturas = spark.read.format("delta").load(s"${config.silverPath}/culturas_por_safra")
        val distinctCulturas = culturas.select("tipo_cultura").distinct().count()
        
        metrics += QualityMetric(
          layer = "silver",
          table = "culturas_por_safra",
          metric = "culture_diversity",
          value = distinctCulturas.toDouble,
          status = if (distinctCulturas > 0) "PASSED" else "FAILED",
          timestamp = executionDate,
          details = s"$distinctCulturas tipos de cultura encontrados"
        )
      }
      
    } catch {
      case e: Exception =>
        metrics += QualityMetric(
          layer = "silver",
          table = "general",
          metric = "error",
          value = 0.0,
          status = "FAILED",
          timestamp = executionDate,
          details = s"Erro ao verificar Silver: ${e.getMessage}"
        )
    }
    
    createReport(executionDate, metrics.toSeq)
  }
  
  def checkGoldQuality(spark: SparkSession, config: AppConfig, executionDate: LocalDateTime): QualityReport = {
    import spark.implicits._
    val metrics = ListBuffer[QualityMetric]()
    
    try {
      // Verificar métricas do dashboard
      if (DeltaTable.isDeltaTable(spark, s"${config.goldPath}/metricas_dashboard")) {
        val metricas = spark.read.format("delta").load(s"${config.goldPath}/metricas_dashboard")
        val latestMetrics = metricas
          .filter(col("process_date") === executionDate.format(DateTimeFormatter.ISO_DATE))
          .collect()
        
        if (latestMetrics.isEmpty) {
          metrics += QualityMetric(
            layer = "gold",
            table = "metricas_dashboard",
            metric = "daily_metrics",
            value = 0.0,
            status = "FAILED",
            timestamp = executionDate,
            details = "Métricas do dia não encontradas"
          )
        } else {
          // CORREÇÃO MÍNIMA: Conversão segura de BigDecimal para Double
          val totalFazendasValue = latestMetrics(0).get(latestMetrics(0).fieldIndex("total_fazendas"))
          val totalHectaresValue = latestMetrics(0).get(latestMetrics(0).fieldIndex("total_hectares"))
          
          val totalFazendas = totalFazendasValue match {
            case bd: java.math.BigDecimal => bd.doubleValue()
            case d: Double => d
            case l: Long => l.toDouble
            case i: Int => i.toDouble
            case _ => 0.0
          }
          
          val totalHectares = totalHectaresValue match {
            case bd: java.math.BigDecimal => bd.doubleValue()
            case d: Double => d
            case f: Float => f.toDouble
            case _ => 0.0
          }
          
          metrics += QualityMetric(
            layer = "gold",
            table = "metricas_dashboard",
            metric = "metrics_completeness",
            value = 100.0,
            status = "PASSED",
            timestamp = executionDate,
            details = f"Total: $totalFazendas%.0f fazendas, $totalHectares%.2f hectares"
          )
        }
      }
      
      // Verificar distribuições
      if (DeltaTable.isDeltaTable(spark, s"${config.goldPath}/distribuicao_por_estado")) {
        val distEstado = spark.read.format("delta").load(s"${config.goldPath}/distribuicao_por_estado")
        val estados = distEstado.select("estado_limpo").distinct().count()
        
        metrics += QualityMetric(
          layer = "gold",
          table = "distribuicao_por_estado",
          metric = "state_coverage",
          value = estados.toDouble,
          status = if (estados > 0) "PASSED" else "FAILED",
          timestamp = executionDate,
          details = s"Dados para $estados estados"
        )
        
        // CORREÇÃO MÍNIMA: Verificar se percentuais somam 100%
        val percentualResult = distEstado
          .agg(sum("percentual_area").as("total"))
          .collect()(0)
          .get(0)
        
        val percentualTotal = percentualResult match {
          case bd: java.math.BigDecimal => bd.doubleValue()
          case d: Double => d
          case f: Float => f.toDouble
          case _ => 0.0
        }
        
        metrics += QualityMetric(
          layer = "gold",
          table = "distribuicao_por_estado",
          metric = "percentage_validation",
          value = percentualTotal,
          status = if (Math.abs(percentualTotal - 100.0) < 0.01) "PASSED" else "FAILED",
          timestamp = executionDate,
          details = f"Soma dos percentuais: $percentualTotal%.2f%%"
        )
      }
      
    } catch {
      case e: Exception =>
        metrics += QualityMetric(
          layer = "gold",
          table = "general",
          metric = "error",
          value = 0.0,
          status = "FAILED",
          timestamp = executionDate,
          details = s"Erro ao verificar Gold: ${e.getMessage}"
        )
    }
    
    createReport(executionDate, metrics.toSeq)
  }
  
  def checkFullPipeline(spark: SparkSession, config: AppConfig, executionDate: LocalDateTime): QualityReport = {
    val bronzeReport = checkBronzeQuality(spark, config, executionDate)
    val silverReport = checkSilverQuality(spark, config, executionDate)
    val goldReport = checkGoldQuality(spark, config, executionDate)
    
    val allMetrics = bronzeReport.metrics ++ silverReport.metrics ++ goldReport.metrics
    createReport(executionDate, allMetrics)
  }
  
  def createReport(executionDate: LocalDateTime, metrics: Seq[QualityMetric]): QualityReport = {
    val passedChecks = metrics.count(_.status == "PASSED")
    val failedChecks = metrics.count(_.status == "FAILED")
    val warningChecks = metrics.count(_.status == "WARNING")
    
    val overallStatus = if (failedChecks > 0) "FAILED" 
                       else if (warningChecks > 0) "PASSED_WITH_WARNINGS"
                       else "PASSED"
    
    QualityReport(
      executionDate = executionDate.format(DateTimeFormatter.ISO_DATE_TIME),
      overallStatus = overallStatus,
      totalChecks = metrics.length,
      passedChecks = passedChecks,
      failedChecks = failedChecks,
      metrics = metrics
    )
  }
  
  def saveQualityReport(spark: SparkSession, config: AppConfig, report: QualityReport): Unit = {
    import spark.implicits._
    
    // Converter métricas para DataFrame
    val metricsDF = report.metrics.toDF()
      .withColumn("execution_date", lit(report.executionDate))
      .withColumn("overall_status", lit(report.overallStatus))
    
    // Salvar como Delta particionado por data
    metricsDF.write
      .format("delta")
      .mode("append")
      .partitionBy("execution_date")
      .save(s"${config.qualityPath}/quality_metrics")
    
    // Salvar relatório resumido
    val summaryDF = Seq(report).toDF()
    summaryDF.write
      .format("delta")
      .mode("append")
      .save(s"${config.qualityPath}/quality_reports")
  }
  
  def printQualityReport(report: QualityReport): Unit = {
    println("\n" + "="*80)
    println(s"DATA QUALITY REPORT - ${report.executionDate}")
    println("="*80)
    println(s"Overall Status: ${report.overallStatus}")
    println(s"Total Checks: ${report.totalChecks}")
    println(s"Passed: ${report.passedChecks}")
    println(s"Failed: ${report.failedChecks}")
    println("\nDetailed Metrics:")
    println("-"*80)
    
    report.metrics.groupBy(_.layer).foreach { case (layer, layerMetrics) =>
      println(s"\n[${layer.toUpperCase}]")
      layerMetrics.foreach { metric =>
        val statusSymbol = metric.status match {
          case "PASSED" => "✓"
          case "FAILED" => "✗"
          case "WARNING" => "⚠"
          case _ => "?"
        }
        println(f"  $statusSymbol%-3s ${metric.table}%-30s ${metric.metric}%-25s: ${metric.details}")
      }
    }
    println("\n" + "="*80)
  }
}