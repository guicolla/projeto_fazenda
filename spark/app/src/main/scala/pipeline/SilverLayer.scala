package pipeline

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import io.delta.tables._
import config.AppConfig

object SilverLayer {
  
  def processProdutores(spark: SparkSession): Unit = {
    import spark.implicits._
    
    val config = AppConfig.load()
    val bronzeProdutores = spark.read.format("delta").load(s"${config.bronzePath}/produtores")
    
    val silverProdutores = bronzeProdutores
      .filter(col("cpf_cnpj").isNotNull && col("nome").isNotNull)
      .withColumn("cpf_cnpj_limpo", regexp_replace(col("cpf_cnpj"), "[^0-9]", ""))
      .withColumn("nome_limpo", trim(upper(col("nome"))))
      .withColumn("tipo_documento", 
        when(length(col("cpf_cnpj_limpo")) === 11, "CPF")
        .when(length(col("cpf_cnpj_limpo")) === 14, "CNPJ")
        .otherwise("INVÁLIDO"))
      .withColumn("cpf_cnpj_valid", 
        when(col("tipo_documento") === "CPF" && length(col("cpf_cnpj_limpo")) === 11 && 
             !col("cpf_cnpj_limpo").rlike("^(\\d)\\1{10}$"), true)
        .when(col("tipo_documento") === "CNPJ" && length(col("cpf_cnpj_limpo")) === 14 && 
             !col("cpf_cnpj_limpo").rlike("^(\\d)\\1{13}$"), true)
        .otherwise(false))
      .withColumn("is_valid", col("cpf_cnpj_valid") && col("nome").isNotNull)
      .withColumn("silver_timestamp", current_timestamp())
      .withColumn("process_date", current_date())
      .dropDuplicates("cpf_cnpj_limpo")
      .filter(col("is_valid") === true)
    silverProdutores.show(truncate = false)
    val targetPath = s"${config.silverPath}/produtores_validados"
    
    if (DeltaTable.isDeltaTable(spark, targetPath)) {
      val deltaTable = DeltaTable.forPath(spark, targetPath)
      
      deltaTable.as("target")
        .merge(
          silverProdutores.as("source"),
          "target.cpf_cnpj_limpo = source.cpf_cnpj_limpo"
        )
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .execute()
    } else {
      silverProdutores.write
        .format("delta")
        .mode("overwrite")
        .save(targetPath)
    }
    
    val validCount = silverProdutores.filter(col("is_valid") === true).count()
    val invalidCount = bronzeProdutores.count() - validCount
    println(s"Produtores processados - Válidos: $validCount, Inválidos: $invalidCount")
  }
  
  def processFazendas(spark: SparkSession): Unit = {
    import spark.implicits._
    
    val config = AppConfig.load()
    
    try {
      // Passo 1: Ler dados Bronze das fazendas
      val fazendasBronze = spark.read.format("delta").load(s"${config.bronzePath}/fazendas")
      println(s"Fazendas Bronze carregadas: ${fazendasBronze.count()}")
      
      // Passo 2: Ler produtores com todas as colunas renomeadas para evitar conflito
      val produtoresBronze = spark.read.format("delta").load(s"${config.bronzePath}/produtores")
      
      val produtoresRenomeados = produtoresBronze.select(
        col("id").as("produtor_pk"),
        col("nome").as("nome_produtor_original"),
        col("cpf_cnpj").as("cpf_cnpj_produtor")
      )
      
      println(s"Produtores carregados: ${produtoresRenomeados.count()}")
      
      // Passo 3: Filtrar fazendas válidas
      val fazendasValidas = fazendasBronze.filter(
        col("area_total") > 0 && 
        col("area_agricultavel") >= 0 && 
        col("area_vegetacao") >= 0 &&
        (col("area_agricultavel") + col("area_vegetacao")) <= col("area_total")
      )
      
      println(s"Fazendas com áreas válidas: ${fazendasValidas.count()}")
      
      // Passo 4: Fazer join explícito sem ambiguidade
      val fazendasComProdutores = fazendasValidas
        .join(produtoresRenomeados, 
              fazendasValidas("produtor_id") === produtoresRenomeados("produtor_pk"), 
              "inner")
        .drop("produtor_pk") // Remove a coluna do join para evitar duplicação
      
      println(s"Fazendas após join: ${fazendasComProdutores.count()}")
      
      // Passo 5: Aplicar transformações com referências explícitas às colunas
      val enrichedFazendas = fazendasComProdutores
        .withColumn("nome_fazenda_limpo", 
                   trim(upper(col("nome_fazenda")))) // Esta é a coluna nome da fazenda
        .withColumn("cidade_limpo", 
                   trim(upper(col("cidade"))))
        .withColumn("estado_limpo", 
                   upper(trim(col("estado"))))
        .withColumn("nome_produtor", 
                   trim(upper(col("nome_produtor_original"))))
        .withColumn("cpf_cnpj", 
                   regexp_replace(col("cpf_cnpj_produtor"), "[^0-9]", ""))
        .withColumn("regiao",
          when(col("estado_limpo").isin("SP", "RJ", "MG", "ES"), "SUDESTE")
          .when(col("estado_limpo").isin("RS", "SC", "PR"), "SUL")
          .when(col("estado_limpo").isin("GO", "MT", "MS", "DF"), "CENTRO_OESTE")
          .when(col("estado_limpo").isin("BA", "SE", "AL", "PE", "PB", "RN", "CE", "PI", "MA"), "NORDESTE")
          .otherwise("NORTE"))
        .withColumn("area_utilizada", 
                   col("area_agricultavel") + col("area_vegetacao"))
        .withColumn("taxa_utilizacao_agricola", 
          when(col("area_total") > 0, 
               round((col("area_agricultavel") / col("area_total")) * 100, 2))
          .otherwise(0))
        .withColumn("taxa_preservacao", 
          when(col("area_total") > 0, 
               round((col("area_vegetacao") / col("area_total")) * 100, 2))
          .otherwise(0))
        .withColumn("area_valid", lit(true))
        .withColumn("classificacao_tamanho",
          when(col("area_total") < 100, "PEQUENA")
          .when(col("area_total") >= 100 && col("area_total") < 1000, "MEDIA")
          .when(col("area_total") >= 1000 && col("area_total") < 5000, "GRANDE")
          .otherwise("MUITO_GRANDE"))
        .withColumn("silver_timestamp", current_timestamp())
        .withColumn("process_date", current_date())
        .drop("nome_produtor_original", "cpf_cnpj_produtor") // Remove colunas temporárias
      
      val finalCount = enrichedFazendas.count()
      println(s"Fazendas enriquecidas: ${finalCount}")
      
      // Passo 6: Selecionar apenas as colunas finais necessárias (opcional para limpeza)
      val finalFazendas = enrichedFazendas.select(
        col("id"),
        col("produtor_id"),
        col("nome_fazenda_limpo"),
        col("cidade_limpo"),
        col("estado_limpo"),
        col("regiao"),
        col("area_total"),
        col("area_agricultavel"),
        col("area_vegetacao"),
        col("area_utilizada"),
        col("taxa_utilizacao_agricola"),
        col("taxa_preservacao"),
        col("classificacao_tamanho"),
        col("nome_produtor"),
        col("cpf_cnpj"),
        col("area_valid"),
        col("silver_timestamp"),
        col("process_date"),
        col("created_at"),
        col("updated_at")
      )
      
      // Passo 7: Salvar dados Silver
      finalFazendas.show(truncate = false)
      finalFazendas.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("estado_limpo", "process_date")
        .save(s"${config.silverPath}/fazendas_enriquecidas")
      
      val totalFazendas = finalCount
      val validAreas = finalFazendas.filter(col("area_valid") === true).count()
      println(s"Fazendas processadas - Total: $totalFazendas, Áreas válidas: $validAreas")
      
    } catch {
      case e: Exception =>
        println(s"Erro no processamento de fazendas: ${e.getMessage}")
        e.printStackTrace()
        throw e
    }
  }

  def processCulturasPorSafra(spark: SparkSession): Unit = {
    import spark.implicits._
    
    val config = AppConfig.load()
    
    try {
      val culturas = spark.read.format("delta").load(s"${config.bronzePath}/culturas")
      val safras = spark.read.format("delta").load(s"${config.bronzePath}/safras")
      val fazendas = spark.read.format("delta").load(s"${config.silverPath}/fazendas_enriquecidas")
      
      val culturasPorSafra = culturas
        .join(safras, culturas("safra_id") === safras("id"))
        .join(fazendas, safras("fazenda_id") === fazendas("id"))
        .groupBy(
          safras("ano").as("ano_safra"),
          fazendas("estado_limpo").as("estado"),
          fazendas("regiao"),
          culturas("tipo_cultura")
        )
        .agg(
          sum(culturas("area_plantada")).as("area_total_plantada"),
          count(culturas("id")).as("quantidade_plantios"),
          avg(culturas("area_plantada")).as("area_media_plantio"),
          min(culturas("area_plantada")).as("area_minima"),
          max(culturas("area_plantada")).as("area_maxima")
        )
        .withColumn("tipo_cultura_limpo", trim(upper(col("tipo_cultura"))))
        .withColumn("categoria_cultura",
          when(col("tipo_cultura_limpo").isin("SOJA", "MILHO", "TRIGO", "ARROZ"), "GRÃOS")
          .when(col("tipo_cultura_limpo").isin("ALGODÃO"), "FIBRA")
          .when(col("tipo_cultura_limpo").isin("CAFÉ", "CACAU"), "PERENE")
          .when(col("tipo_cultura_limpo").isin("CANA-DE-AÇÚCAR"), "ENERGIA")
          .when(col("tipo_cultura_limpo").isin("FEIJÃO", "SORGO", "CEVADA"), "OUTROS_GRÃOS")
          .otherwise("OUTROS"))
        .withColumn("silver_timestamp", current_timestamp())
        .withColumn("process_date", current_date())
        .filter(col("area_total_plantada") > 0 && col("ano_safra") >= 2000 && col("ano_safra") <= 2030)
      culturasPorSafra.show(truncate = false)
      culturasPorSafra.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("ano_safra", "estado")
        .save(s"${config.silverPath}/culturas_por_safra")
      
      val distinctCulturas = culturasPorSafra.select("tipo_cultura").distinct().count()
      val totalArea = culturasPorSafra.agg(sum("area_total_plantada")).collect()(0)(0)
      println(s"Culturas processadas - Tipos distintos: $distinctCulturas, Área total: $totalArea ha")
      
    } catch {
      case e: Exception =>
        println(s"Erro no processamento de culturas: ${e.getMessage}")
        e.printStackTrace()
        throw e
    }
  }
  
  def processTable(args: Array[String]): Unit = {
    if (args.length < 1) {
      throw new IllegalArgumentException("Tipo de processamento é obrigatório")
    }
    
    val processType = args(0)
    val spark = utils.SparkSessionBuilder.buildSession(s"Silver Layer - $processType")
    
    try {
      processType match {
        case "produtores" => processProdutores(spark)
        case "fazendas" => processFazendas(spark)
        case "culturas_safra" => processCulturasPorSafra(spark)
        case _ => throw new IllegalArgumentException(s"Tipo de processamento inválido: $processType")
      }
    } finally {
      spark.stop()
    }
  }
  
  def main(args: Array[String]): Unit = {
    processTable(args)
  }
}