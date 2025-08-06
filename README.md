
# 📦 Projeto de Pipeline de Dados com Airflow, Spark e PostgreSQL

Este repositório contém um pipeline de dados completo com camadas Bronze, Silver e Gold usando Apache Spark, Airflow e PostgreSQL. Tudo roda com Docker.

---

## ✅ O que esse sistema faz

- Processa dados em três camadas (Bronze, Silver e Gold)
- Orquestra tudo com o Airflow
- Usa PostgreSQL como base de dados
- Contêineres Docker prontos pra uso

---

## 🧱 Estrutura dos diretórios

```
projeto_serasa_final_v5/
├── .env                           # Variáveis de ambiente
├── docker-compose.yml            # Sobe todos os serviços
├── airflow/
│   ├── Dockerfile
│   ├── init-airflow.sh
│   ├── requirements.txt
│   └── dags/
│       └── medallion_pipeline_dag.py
├── postgres/
│   ├── init-db.sql
│   └── seed-data.sql
└── spark/
    ├── Dockerfile
    ├── start-spark.sh
    └── app/
        ├── build.sbt
        ├── src/main/scala/
            ├── Main.scala
            ├── config/AppConfig.scala
            ├── pipeline/BronzeLayer.scala
            ├── pipeline/SilverLayer.scala
            ├── pipeline/GoldLayer.scala
            ├── quality/DataQualityChecker.scala
            ├── transformations/DataEnricher.scala
            ├── transformations/DataValidator.scala
            └── utils/SparkSessionBuilder.scala
```

---

## 🚀 Como subir

### 1. Pré-requisitos

- Docker
- Docker Compose

### 2. Clonar o projeto

```bash
git clone <seu-repo>
cd projeto_fazendas
```

### 3. Subir os containers

```bash
docker-compose up --build
```

- Airflow Web UI: http://localhost:8080  
  Login: `admin` / Senha: `admin`

---

## 💡 Como funciona

1. **Bronze**: lê dados brutos
2. **Silver**: limpa e valida
3. **Gold**: enriquece e prepara pra análise

A DAG principal está em `airflow/dags/medallion_pipeline_dag.py`.

---

## 🧪 Testar

- Simule ingestão com `postgres/seed-data.sql`
- Rode a DAG no Airflow manualmente

---

## 🧹 Desligar

```bash
docker-compose down
# ou para apagar tudo:
docker-compose down -v
```

---

## ⚠️ Observações

- Spark roda em modo local dentro do container
- Se quiser ver o Spark UI, terá que expor a porta no Dockerfile
- Tudo configurado pra facilitar testes e evolução

