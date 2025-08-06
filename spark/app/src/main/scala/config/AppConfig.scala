package config

import com.typesafe.config.{Config, ConfigFactory}

case class AppConfig(
  jdbcUrl: String,
  dbUser: String,
  dbPassword: String,
  dataPath: String,
  bronzePath: String,
  silverPath: String,
  goldPath: String,
  qualityPath: String
)

object AppConfig {
  def load(): AppConfig = {
    val host = sys.env.getOrElse("POSTGRES_HOST", "postgres-rural")
    val db = sys.env.getOrElse("POSTGRES_DB", "rural_db")
    val user = sys.env.getOrElse("POSTGRES_USER", "rural_user")
    val password = sys.env.getOrElse("POSTGRES_PASSWORD", "rural_pass")
    val dataPath = sys.env.getOrElse("DATA_PATH", "/data")
    
    AppConfig(
      jdbcUrl = s"jdbc:postgresql://$host:5432/$db",
      dbUser = user,
      dbPassword = password,
      dataPath = dataPath,
      bronzePath = s"$dataPath/bronze",
      silverPath = s"$dataPath/silver",
      goldPath = s"$dataPath/gold",
      qualityPath = s"$dataPath/quality"
    )
  }
}