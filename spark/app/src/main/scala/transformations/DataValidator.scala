package transformations

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object DataValidator {
  
  def validateCpfCnpj(df: DataFrame): DataFrame = {
    df.withColumn("cpf_cnpj_clean", regexp_replace(col("cpf_cnpj"), "[^0-9]", ""))
      .withColumn("cpf_cnpj_length", length(col("cpf_cnpj_clean")))
      .withColumn("cpf_cnpj_type", 
        when(col("cpf_cnpj_length") === 11, "CPF")
        .when(col("cpf_cnpj_length") === 14, "CNPJ")
        .otherwise("INVALID")
      )
      .withColumn("cpf_cnpj_valid", 
        when(col("cpf_cnpj_type") === "CPF", validateCpfUDF(col("cpf_cnpj_clean")))
        .when(col("cpf_cnpj_type") === "CNPJ", validateCnpjUDF(col("cpf_cnpj_clean")))
        .otherwise(false)
      )
  }
  
  def normalizeNames(df: DataFrame): DataFrame = {
    df.withColumn("nome", 
      trim(
        regexp_replace(
          upper(col("nome")), 
          "\\s+", 
          " "
        )
      )
    )
  }
  
  def validateAreas(df: DataFrame): DataFrame = {
    df.withColumn("area_valid", 
      (col("area_agricultavel") >= 0) && 
      (col("area_vegetacao") >= 0) && 
      (col("area_total") > 0) &&
      (col("area_agricultavel") + col("area_vegetacao") <= col("area_total"))
    )
    .withColumn("area_discrepancy", 
      col("area_total") - (col("area_agricultavel") + col("area_vegetacao"))
    )
  }
  
  // UDF para validar CPF
  val validateCpfUDF = udf((cpf: String) => {
    if (cpf == null || cpf.length != 11) false
    else {
      val digits = cpf.map(_.asDigit).toArray
      
      // Verifica se todos os dígitos são iguais
      if (digits.distinct.length == 1) false
      else {
        // Calcula primeiro dígito verificador
        var sum = 0
        for (i <- 0 until 9) {
          sum += digits(i) * (10 - i)
        }
        val firstDigit = 11 - (sum % 11)
        val expectedFirst = if (firstDigit > 9) 0 else firstDigit
        
        if (digits(9) != expectedFirst) false
        else {
          // Calcula segundo dígito verificador
          sum = 0
          for (i <- 0 until 10) {
            sum += digits(i) * (11 - i)
          }
          val secondDigit = 11 - (sum % 11)
          val expectedSecond = if (secondDigit > 9) 0 else secondDigit
          
          digits(10) == expectedSecond
        }
      }
    }
  })
  
  // UDF para validar CNPJ
  val validateCnpjUDF = udf((cnpj: String) => {
    if (cnpj == null || cnpj.length != 14) false
    else {
      val digits = cnpj.map(_.asDigit).toArray
      
      // Verifica se todos os dígitos são iguais
      if (digits.distinct.length == 1) false
      else {
        // Calcula primeiro dígito verificador
        val weights1 = Array(5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
        var sum = 0
        for (i <- 0 until 12) {
          sum += digits(i) * weights1(i)
        }
        val firstDigit = 11 - (sum % 11)
        val expectedFirst = if (firstDigit > 9) 0 else firstDigit
        
        if (digits(12) != expectedFirst) false
        else {
          // Calcula segundo dígito verificador
          val weights2 = Array(6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
          sum = 0
          for (i <- 0 until 13) {
            sum += digits(i) * weights2(i)
          }
          val secondDigit = 11 - (sum % 11)
          val expectedSecond = if (secondDigit > 9) 0 else secondDigit
          
          digits(13) == expectedSecond
        }
      }
    }
  })
}