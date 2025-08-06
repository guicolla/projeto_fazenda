package transformations

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object DataEnricher {
  
  def enrichWithRegion(df: DataFrame): DataFrame = {
    val estadoToRegiao = Map(
      "AC" -> "Norte", "AL" -> "Nordeste", "AP" -> "Norte", "AM" -> "Norte",
      "BA" -> "Nordeste", "CE" -> "Nordeste", "DF" -> "Centro-Oeste", "ES" -> "Sudeste",
      "GO" -> "Centro-Oeste", "MA" -> "Nordeste", "MT" -> "Centro-Oeste", "MS" -> "Centro-Oeste",
      "MG" -> "Sudeste", "PA" -> "Norte", "PB" -> "Nordeste", "PR" -> "Sul",
      "PE" -> "Nordeste", "PI" -> "Nordeste", "RJ" -> "Sudeste", "RN" -> "Nordeste",
      "RS" -> "Sul", "RO" -> "Norte", "RR" -> "Norte", "SC" -> "Sul",
      "SP" -> "Sudeste", "SE" -> "Nordeste", "TO" -> "Norte"
    )
    
    val regiaoUDF = udf((estado: String) => estadoToRegiao.getOrElse(estado, "Desconhecida"))
    
    df.withColumn("regiao", regiaoUDF(col("estado")))
  }
  
  def calculateUtilizationRates(df: DataFrame): DataFrame = {
    df.withColumn("taxa_utilizacao_agricola", 
      when(col("area_total") > 0, 
        (col("area_agricultavel") / col("area_total")) * 100
      ).otherwise(0.0)
    )
    .withColumn("taxa_preservacao", 
      when(col("area_total") > 0, 
        (col("area_vegetacao") / col("area_total")) * 100
      ).otherwise(0.0)
    )
    .withColumn("classificacao_fazenda",
      when(col("area_total") < 100, "Pequena")
      .when(col("area_total") < 500, "Média")
      .when(col("area_total") < 1000, "Grande")
      .otherwise("Muito Grande")
    )
    .withColumn("sustentabilidade_score",
      when(col("taxa_preservacao") >= 30, "A")
      .when(col("taxa_preservacao") >= 20, "B")
      .when(col("taxa_preservacao") >= 10, "C")
      .otherwise("D")
    )
  }
  
  def enrichCulturesWithSeason(df: DataFrame): DataFrame = {
    val culturaToSeason = Map(
      "Soja" -> "Verão",
      "Milho" -> "Verão/Safrinha",
      "Trigo" -> "Inverno",
      "Algodão" -> "Verão",
      "Café" -> "Perene",
      "Cana-de-açúcar" -> "Perene",
      "Feijão" -> "Múltiplas",
      "Sorgo" -> "Safrinha",
      "Cacau" -> "Perene",
      "Cevada" -> "Inverno"
    )
    
    val seasonUDF = udf((cultura: String) => culturaToSeason.getOrElse(cultura, "Não classificada"))
    
    df.withColumn("epoca_plantio", seasonUDF(col("tipo_cultura")))
  }
  
  def calculateProductivityMetrics(df: DataFrame): DataFrame = {
    df.withColumn("produtividade_estimada",
      when(col("tipo_cultura") === "Soja", col("area_plantada") * 3.5)
      .when(col("tipo_cultura") === "Milho", col("area_plantada") * 8.0)
      .when(col("tipo_cultura") === "Trigo", col("area_plantada") * 2.5)
      .when(col("tipo_cultura") === "Algodão", col("area_plantada") * 1.8)
      .when(col("tipo_cultura") === "Café", col("area_plantada") * 1.5)
      .otherwise(col("area_plantada") * 2.0)
    )
    .withColumn("valor_estimado",
      when(col("tipo_cultura") === "Soja", col("produtividade_estimada") * 2500)
      .when(col("tipo_cultura") === "Milho", col("produtividade_estimada") * 1200)
      .when(col("tipo_cultura") === "Café", col("produtividade_estimada") * 8000)
      .when(col("tipo_cultura") === "Algodão", col("produtividade_estimada") * 5000)
      .otherwise(col("produtividade_estimada") * 1500)
    )
  }
}