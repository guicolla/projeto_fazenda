-- Garantir que o banco rural_db existe
-- Conecte-se ao banco de dados padrão para criação de bancos
\c postgres

-- Nesta etapa poderíamos criar o banco de dados principal da aplicação,
-- porém a imagem oficial do Postgres já o cria de acordo com a variável
-- de ambiente `POSTGRES_DB` (definida como `rural_db` no docker‑compose).
-- Portanto não tentamos criá-lo aqui para evitar erros de sintaxe. Caso
-- o banco não exista, o comando abaixo falhará e você precisará criá-lo
-- manualmente.

-- Conecte-se ao banco correto para criação do schema e tabelas.
\c rural_db

-- Criar schema
CREATE SCHEMA IF NOT EXISTS rural;

-- Tabela de Produtores
CREATE TABLE IF NOT EXISTS produtores (
    id SERIAL PRIMARY KEY,
    cpf_cnpj VARCHAR(14) UNIQUE NOT NULL,
    nome VARCHAR(255) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de Fazendas
CREATE TABLE IF NOT EXISTS fazendas (
    id SERIAL PRIMARY KEY,
    produtor_id INTEGER REFERENCES produtores(id) ON DELETE CASCADE,
    nome_fazenda VARCHAR(255) NOT NULL,
    cidade VARCHAR(255) NOT NULL,
    estado VARCHAR(2) NOT NULL,
    area_total DECIMAL(10,2) NOT NULL,
    area_agricultavel DECIMAL(10,2) NOT NULL,
    area_vegetacao DECIMAL(10,2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT check_areas CHECK (area_agricultavel + area_vegetacao <= area_total),
    CONSTRAINT check_area_total CHECK (area_total > 0),
    CONSTRAINT check_area_agricultavel CHECK (area_agricultavel >= 0),
    CONSTRAINT check_area_vegetacao CHECK (area_vegetacao >= 0)
);

-- Tabela de Safras
CREATE TABLE IF NOT EXISTS safras (
    id SERIAL PRIMARY KEY,
    fazenda_id INTEGER REFERENCES fazendas(id) ON DELETE CASCADE,
    ano INTEGER NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT unique_safra_fazenda UNIQUE (fazenda_id, ano),
    CONSTRAINT check_ano CHECK (ano >= 2000 AND ano <= 2050)
);

-- Tabela de Culturas
CREATE TABLE IF NOT EXISTS culturas (
    id SERIAL PRIMARY KEY,
    safra_id INTEGER REFERENCES safras(id) ON DELETE CASCADE,
    tipo_cultura VARCHAR(100) NOT NULL,
    area_plantada DECIMAL(10,2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT check_area_plantada CHECK (area_plantada > 0)
);

-- =============================================
-- TABELAS GOLD (Métricas e Dashboard)
-- =============================================

-- Tabela para métricas gerais do dashboard
CREATE TABLE IF NOT EXISTS metricas_dashboard (
    id SERIAL PRIMARY KEY,
    total_fazendas BIGINT NOT NULL,
    total_hectares DECIMAL(15,2) NOT NULL,
    total_area_agricultavel DECIMAL(15,2) NOT NULL,
    total_area_vegetacao DECIMAL(15,2) NOT NULL,
    media_utilizacao_agricola DECIMAL(5,2),
    media_preservacao DECIMAL(5,2),
    total_produtores BIGINT NOT NULL,
    total_estados INTEGER NOT NULL,
    process_date DATE NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT unique_metricas_date UNIQUE (process_date)
);

-- Tabela para distribuição por estado
CREATE TABLE IF NOT EXISTS distribuicao_estados (
    id SERIAL PRIMARY KEY,
    estado_limpo VARCHAR(50) NOT NULL,
    regiao VARCHAR(50),
    quantidade_fazendas BIGINT NOT NULL,
    area_total DECIMAL(15,2) NOT NULL,
    area_agricultavel DECIMAL(15,2) NOT NULL,
    area_vegetacao DECIMAL(15,2) NOT NULL,
    media_utilizacao DECIMAL(5,2),
    media_preservacao DECIMAL(5,2),
    quantidade_produtores BIGINT NOT NULL,
    percentual_fazendas DECIMAL(5,2) NOT NULL,
    percentual_area DECIMAL(5,2) NOT NULL,
    process_date DATE NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT unique_distribuicao_estado_date UNIQUE (estado_limpo, process_date)
);

-- Tabela para distribuição por cultura
CREATE TABLE IF NOT EXISTS distribuicao_culturas (
    id SERIAL PRIMARY KEY,
    tipo_cultura VARCHAR(100) NOT NULL,
    area_total DECIMAL(15,2) NOT NULL,
    total_plantios BIGINT NOT NULL,
    area_media DECIMAL(10,2) NOT NULL,
    estados_com_cultura BIGINT NOT NULL,
    safras_com_cultura BIGINT NOT NULL,
    percentual_area DECIMAL(5,2) NOT NULL,
    ranking_area INTEGER NOT NULL,
    process_date DATE NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT unique_distribuicao_cultura_date UNIQUE (tipo_cultura, process_date)
);

-- Tabela para uso do solo agregado
CREATE TABLE IF NOT EXISTS uso_solo (
    id SERIAL PRIMARY KEY,
    tipo_uso VARCHAR(50) NOT NULL,
    area DECIMAL(15,2) NOT NULL,
    percentual DECIMAL(5,2) NOT NULL,
    process_date DATE NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT unique_uso_solo_date UNIQUE (tipo_uso, process_date)
);

-- Tabela para tendências temporais
CREATE TABLE IF NOT EXISTS tendencias_temporais (
    id SERIAL PRIMARY KEY,
    ano_safra INTEGER NOT NULL,
    tipo_cultura VARCHAR(100) NOT NULL,
    area_total DECIMAL(15,2) NOT NULL,
    total_plantios BIGINT NOT NULL,
    crescimento_yoy DECIMAL(5,2),
    process_date DATE NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT unique_tendencia_cultura_ano_date UNIQUE (ano_safra, tipo_cultura, process_date)
);

-- Índices para performance
CREATE INDEX idx_fazendas_produtor ON fazendas(produtor_id);
CREATE INDEX idx_fazendas_estado ON fazendas(estado);
CREATE INDEX idx_safras_fazenda ON safras(fazenda_id);
CREATE INDEX idx_safras_ano ON safras(ano);
CREATE INDEX idx_culturas_safra ON culturas(safra_id);
CREATE INDEX idx_culturas_tipo ON culturas(tipo_cultura);

-- Índices para tabelas Gold
CREATE INDEX IF NOT EXISTS idx_metricas_dashboard_date ON metricas_dashboard(process_date);
CREATE INDEX IF NOT EXISTS idx_distribuicao_estados_date ON distribuicao_estados(process_date);
CREATE INDEX IF NOT EXISTS idx_distribuicao_estados_regiao ON distribuicao_estados(regiao);
CREATE INDEX IF NOT EXISTS idx_distribuicao_culturas_date ON distribuicao_culturas(process_date);
CREATE INDEX IF NOT EXISTS idx_distribuicao_culturas_ranking ON distribuicao_culturas(ranking_area);
CREATE INDEX IF NOT EXISTS idx_uso_solo_date ON uso_solo(process_date);
CREATE INDEX IF NOT EXISTS idx_tendencias_ano ON tendencias_temporais(ano_safra);
CREATE INDEX IF NOT EXISTS idx_tendencias_cultura ON tendencias_temporais(tipo_cultura);
CREATE INDEX IF NOT EXISTS idx_tendencias_date ON tendencias_temporais(process_date);

-- Triggers para updated_at
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_produtores_updated_at BEFORE UPDATE ON produtores
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_fazendas_updated_at BEFORE UPDATE ON fazendas
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_safras_updated_at BEFORE UPDATE ON safras
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_culturas_updated_at BEFORE UPDATE ON culturas
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();