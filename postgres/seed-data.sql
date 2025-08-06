-- Inserir Produtores
INSERT INTO produtores (cpf_cnpj, nome) VALUES
('12345678901', 'João Silva'),
('98765432101', 'Maria Santos'),
('11223344556', 'Pedro Oliveira'),
('12345678000195', 'Fazenda ABC Ltda'),
('98765432000110', 'Agropecuária XYZ S.A.'),
('55667788000199', 'Grupo Rural Brasil'),
('33445566000177', 'Cooperativa Sul'),
('77889900000155', 'AgroTech Solutions'),
('44556677889', 'Ana Paula Costa'),
('99887766554', 'Carlos Mendes');

-- Inserir Fazendas
INSERT INTO fazendas (produtor_id, nome_fazenda, cidade, estado, area_total, area_agricultavel, area_vegetacao) VALUES
-- João Silva
(1, 'Fazenda Boa Vista', 'Ribeirão Preto', 'SP', 1500.00, 1200.00, 300.00),
(1, 'Sítio São João', 'Franca', 'SP', 200.00, 150.00, 50.00),
-- Maria Santos
(2, 'Fazenda Santa Maria', 'Uberlândia', 'MG', 2500.00, 2000.00, 500.00),
-- Pedro Oliveira
(3, 'Fazenda Esperança', 'Rio Verde', 'GO', 3000.00, 2400.00, 600.00),
(3, 'Fazenda Nova Era', 'Jataí', 'GO', 1800.00, 1500.00, 300.00),
-- Fazenda ABC Ltda
(4, 'Fazenda Industrial', 'Sorriso', 'MT', 5000.00, 4000.00, 1000.00),
(4, 'Fazenda Modelo', 'Lucas do Rio Verde', 'MT', 3500.00, 2800.00, 700.00),
-- Agropecuária XYZ
(5, 'Fazenda Grande', 'Barreiras', 'BA', 4000.00, 3200.00, 800.00),
-- Grupo Rural Brasil
(6, 'Fazenda Central', 'Luís Eduardo Magalhães', 'BA', 6000.00, 4800.00, 1200.00),
(6, 'Fazenda Sul', 'Cruz das Almas', 'BA', 2000.00, 1600.00, 400.00),
-- Cooperativa Sul
(7, 'Fazenda Cooperada I', 'Passo Fundo', 'RS', 1200.00, 1000.00, 200.00),
(7, 'Fazenda Cooperada II', 'Carazinho', 'RS', 800.00, 650.00, 150.00),
-- AgroTech Solutions
(8, 'Fazenda Tecnológica', 'Cascavel', 'PR', 2200.00, 1800.00, 400.00),
-- Ana Paula Costa
(9, 'Fazenda Bela Vista', 'Dourados', 'MS', 1500.00, 1200.00, 300.00),
-- Carlos Mendes
(10, 'Fazenda Progresso', 'Campo Grande', 'MS', 900.00, 700.00, 200.00);

-- Inserir Safras
-- Safras 2021
INSERT INTO safras (fazenda_id, ano) VALUES
(1, 2021), (2, 2021), (3, 2021), (4, 2021), (5, 2021),
(6, 2021), (7, 2021), (8, 2021), (9, 2021), (10, 2021),
(11, 2021), (12, 2021), (13, 2021), (14, 2021), (15, 2021);

-- Safras 2022
INSERT INTO safras (fazenda_id, ano) VALUES
(1, 2022), (2, 2022), (3, 2022), (4, 2022), (5, 2022),
(6, 2022), (7, 2022), (8, 2022), (9, 2022), (10, 2022),
(11, 2022), (12, 2022), (13, 2022), (14, 2022), (15, 2022);

-- Safras 2023
INSERT INTO safras (fazenda_id, ano) VALUES
(1, 2023), (2, 2023), (3, 2023), (4, 2023), (5, 2023),
(6, 2023), (7, 2023), (8, 2023), (9, 2023), (10, 2023),
(11, 2023), (12, 2023), (13, 2023), (14, 2023), (15, 2023);

-- Safras 2024
INSERT INTO safras (fazenda_id, ano) VALUES
(1, 2024), (3, 2024), (5, 2024), (7, 2024), (9, 2024),
(11, 2024), (13, 2024), (15, 2024);

-- Inserir Culturas (área plantada em hectares)
-- 2021
INSERT INTO culturas (safra_id, tipo_cultura, area_plantada) VALUES
-- Fazenda Boa Vista (SP)
(1, 'Soja', 800.00), (1, 'Milho', 400.00),
-- Sítio São João (SP)
(2, 'Café', 150.00),
-- Fazenda Santa Maria (MG)
(3, 'Soja', 1200.00), (3, 'Milho', 800.00),
-- Fazenda Esperança (GO)
(4, 'Soja', 1600.00), (4, 'Milho', 800.00),
-- Fazenda Nova Era (GO)
(5, 'Algodão', 1000.00), (5, 'Soja', 500.00),
-- Fazenda Industrial (MT)
(6, 'Soja', 2500.00), (6, 'Milho', 1500.00),
-- Fazenda Modelo (MT)
(7, 'Algodão', 1800.00), (7, 'Soja', 1000.00),
-- Fazenda Grande (BA)
(8, 'Soja', 2000.00), (8, 'Algodão', 1200.00),
-- Fazenda Central (BA)
(9, 'Soja', 3000.00), (9, 'Milho', 1800.00),
-- Fazenda Sul (BA)
(10, 'Café', 1000.00), (10, 'Cacau', 600.00),
-- Fazenda Cooperada I (RS)
(11, 'Trigo', 600.00), (11, 'Soja', 400.00),
-- Fazenda Cooperada II (RS)
(12, 'Trigo', 400.00), (12, 'Milho', 250.00),
-- Fazenda Tecnológica (PR)
(13, 'Soja', 1000.00), (13, 'Milho', 800.00),
-- Fazenda Bela Vista (MS)
(14, 'Soja', 800.00), (14, 'Milho', 400.00),
-- Fazenda Progresso (MS)
(15, 'Soja', 500.00), (15, 'Feijão', 200.00);

-- 2022
INSERT INTO culturas (safra_id, tipo_cultura, area_plantada) VALUES
-- Fazenda Boa Vista (SP)
(16, 'Milho', 700.00), (16, 'Soja', 500.00),
-- Sítio São João (SP)
(17, 'Café', 150.00),
-- Fazenda Santa Maria (MG)
(18, 'Milho', 1000.00), (18, 'Soja', 1000.00),
-- Fazenda Esperança (GO)
(19, 'Soja', 1800.00), (19, 'Sorgo', 600.00),
-- Fazenda Nova Era (GO)
(20, 'Soja', 900.00), (20, 'Algodão', 600.00),
-- Fazenda Industrial (MT)
(21, 'Milho', 2000.00), (21, 'Soja', 2000.00),
-- Fazenda Modelo (MT)
(22, 'Soja', 1500.00), (22, 'Algodão', 1300.00),
-- Fazenda Grande (BA)
(23, 'Algodão', 1600.00), (23, 'Soja', 1600.00),
-- Fazenda Central (BA)
(24, 'Milho', 2400.00), (24, 'Soja', 2400.00),
-- Fazenda Sul (BA)
(25, 'Café', 1000.00), (25, 'Cacau', 600.00),
-- Fazenda Cooperada I (RS)
(26, 'Soja', 500.00), (26, 'Trigo', 500.00),
-- Fazenda Cooperada II (RS)
(27, 'Milho', 350.00), (27, 'Trigo', 300.00),
-- Fazenda Tecnológica (PR)
(28, 'Milho', 900.00), (28, 'Soja', 900.00),
-- Fazenda Bela Vista (MS)
(29, 'Milho', 600.00), (29, 'Soja', 600.00),
-- Fazenda Progresso (MS)
(30, 'Feijão', 300.00), (30, 'Soja', 400.00);

-- 2023
INSERT INTO culturas (safra_id, tipo_cultura, area_plantada) VALUES
-- Fazenda Boa Vista (SP)
(31, 'Soja', 900.00), (31, 'Cana-de-açúcar', 300.00),
-- Sítio São João (SP)
(32, 'Café', 150.00),
-- Fazenda Santa Maria (MG)
(33, 'Soja', 1500.00), (33, 'Milho', 500.00),
-- Fazenda Esperança (GO)
(34, 'Milho', 1200.00), (34, 'Soja', 1200.00),
-- Fazenda Nova Era (GO)
(35, 'Soja', 1200.00), (35, 'Sorgo', 300.00),
-- Fazenda Industrial (MT)
(36, 'Soja', 3000.00), (36, 'Milho', 1000.00),
-- Fazenda Modelo (MT)
(37, 'Algodão', 2000.00), (37, 'Soja', 800.00),
-- Fazenda Grande (BA)
(38, 'Soja', 2200.00), (38, 'Feijão', 1000.00),
-- Fazenda Central (BA)
(39, 'Soja', 3500.00), (39, 'Algodão', 1300.00),
-- Fazenda Sul (BA)
(40, 'Café', 1200.00), (40, 'Cacau', 400.00),
-- Fazenda Cooperada I (RS)
(41, 'Trigo', 700.00), (41, 'Soja', 300.00),
-- Fazenda Cooperada II (RS)
(42, 'Soja', 400.00), (42, 'Trigo', 250.00),
-- Fazenda Tecnológica (PR)
(43, 'Soja', 1200.00), (43, 'Milho', 600.00),
-- Fazenda Bela Vista (MS)
(44, 'Soja', 900.00), (44, 'Milho', 300.00),
-- Fazenda Progresso (MS)
(45, 'Soja', 600.00), (45, 'Sorgo', 100.00);

-- 2024 (parcial - algumas fazendas)
INSERT INTO culturas (safra_id, tipo_cultura, area_plantada) VALUES
-- Fazenda Boa Vista (SP)
(46, 'Soja', 1000.00), (46, 'Milho', 200.00),
-- Fazenda Santa Maria (MG)
(47, 'Café', 800.00), (47, 'Soja', 1200.00),
-- Fazenda Nova Era (GO)
(48, 'Algodão', 1100.00), (48, 'Soja', 400.00),
-- Fazenda Modelo (MT)
(49, 'Soja', 1800.00), (49, 'Milho', 1000.00),
-- Fazenda Central (BA)
(50, 'Soja', 4000.00), (50, 'Sorgo', 800.00),
-- Fazenda Cooperada I (RS)
(51, 'Trigo', 800.00), (51, 'Cevada', 200.00),
-- Fazenda Tecnológica (PR)
(52, 'Soja', 1400.00), (52, 'Feijão', 400.00),
-- Fazenda Progresso (MS)
(53, 'Milho', 500.00), (53, 'Soja', 200.00);

-- Estatísticas finais
SELECT 
    'Total de Produtores' as metrica, 
    COUNT(*) as valor 
FROM produtores
UNION ALL
SELECT 
    'Total de Fazendas', 
    COUNT(*) 
FROM fazendas
UNION ALL
SELECT 
    'Total de Safras', 
    COUNT(*) 
FROM safras
UNION ALL
SELECT 
    'Total de Culturas', 
    COUNT(*) 
FROM culturas
UNION ALL
SELECT 
    'Área Total (ha)', 
    SUM(area_total) 
FROM fazendas;