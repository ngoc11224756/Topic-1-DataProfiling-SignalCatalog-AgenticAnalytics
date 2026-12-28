-- Lightweight Brazilian location reference tables in `gold` schema for M4 NL->SQL validation.
-- Enables exact & trigram lookup of states, IBGE regions, capitals, and database-backed cities
-- without exposing raw MinIO Silver Parquet directly to the M4 agent.

CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS gold.state_ref (
    state_code TEXT PRIMARY KEY CHECK (state_code ~ '^[A-Z]{2}$'),
    state_name TEXT NOT NULL,
    state_name_norm TEXT NOT NULL UNIQUE,
    region TEXT NOT NULL,
    region_pt TEXT NOT NULL,
    capital_city TEXT NOT NULL,
    capital_city_norm TEXT NOT NULL
);

INSERT INTO gold.state_ref (
    state_code,
    state_name,
    state_name_norm,
    region,
    region_pt,
    capital_city,
    capital_city_norm
) VALUES
    ('AC', 'Acre', 'acre', 'North', 'Norte', 'Rio Branco', 'riobranco'),
    ('AL', 'Alagoas', 'alagoas', 'Northeast', 'Nordeste', 'Maceió', 'maceio'),
    ('AP', 'Amapá', 'amapa', 'North', 'Norte', 'Macapá', 'macapa'),
    ('AM', 'Amazonas', 'amazonas', 'North', 'Norte', 'Manaus', 'manaus'),
    ('BA', 'Bahia', 'bahia', 'Northeast', 'Nordeste', 'Salvador', 'salvador'),
    ('CE', 'Ceará', 'ceara', 'Northeast', 'Nordeste', 'Fortaleza', 'fortaleza'),
    ('DF', 'Distrito Federal', 'distritofederal', 'Central-West', 'Centro-Oeste', 'Brasília', 'brasilia'),
    ('ES', 'Espírito Santo', 'espiritosanto', 'Southeast', 'Sudeste', 'Vitória', 'vitoria'),
    ('GO', 'Goiás', 'goias', 'Central-West', 'Centro-Oeste', 'Goiânia', 'goiania'),
    ('MA', 'Maranhão', 'maranhao', 'Northeast', 'Nordeste', 'São Luís', 'saoluis'),
    ('MT', 'Mato Grosso', 'matogrosso', 'Central-West', 'Centro-Oeste', 'Cuiabá', 'cuiaba'),
    ('MS', 'Mato Grosso do Sul', 'matogrossodosul', 'Central-West', 'Centro-Oeste', 'Campo Grande', 'campogrande'),
    ('MG', 'Minas Gerais', 'minasgerais', 'Southeast', 'Sudeste', 'Belo Horizonte', 'belohorizonte'),
    ('PA', 'Pará', 'para', 'North', 'Norte', 'Belém', 'belem'),
    ('PB', 'Paraíba', 'paraiba', 'Northeast', 'Nordeste', 'João Pessoa', 'joaopessoa'),
    ('PR', 'Paraná', 'parana', 'South', 'Sul', 'Curitiba', 'curitiba'),
    ('PE', 'Pernambuco', 'pernambuco', 'Northeast', 'Nordeste', 'Recife', 'recife'),
    ('PI', 'Piauí', 'piaui', 'Northeast', 'Nordeste', 'Teresina', 'teresina'),
    ('RJ', 'Rio de Janeiro', 'riodejaneiro', 'Southeast', 'Sudeste', 'Rio de Janeiro', 'riodejaneiro'),
    ('RN', 'Rio Grande do Norte', 'riograndedonorte', 'Northeast', 'Nordeste', 'Natal', 'natal'),
    ('RS', 'Rio Grande do Sul', 'riograndedosul', 'South', 'Sul', 'Porto Alegre', 'portoalegre'),
    ('RO', 'Rondônia', 'rondonia', 'North', 'Norte', 'Porto Velho', 'portovelho'),
    ('RR', 'Roraima', 'roraima', 'North', 'Norte', 'Boa Vista', 'boavista'),
    ('SC', 'Santa Catarina', 'santacatarina', 'South', 'Sul', 'Florianópolis', 'florianopolis'),
    ('SP', 'São Paulo', 'saopaulo', 'Southeast', 'Sudeste', 'São Paulo', 'saopaulo'),
    ('SE', 'Sergipe', 'sergipe', 'Northeast', 'Nordeste', 'Aracaju', 'aracaju'),
    ('TO', 'Tocantins', 'tocantins', 'North', 'Norte', 'Palmas', 'palmas')
ON CONFLICT (state_code) DO UPDATE SET
    state_name = EXCLUDED.state_name,
    state_name_norm = EXCLUDED.state_name_norm,
    region = EXCLUDED.region,
    region_pt = EXCLUDED.region_pt,
    capital_city = EXCLUDED.capital_city,
    capital_city_norm = EXCLUDED.capital_city_norm;

CREATE TABLE IF NOT EXISTS gold.city_ref (
    city_norm TEXT NOT NULL,
    state_code TEXT NOT NULL REFERENCES gold.state_ref(state_code),
    display_city TEXT NOT NULL,
    customer_count INTEGER NOT NULL DEFAULT 0 CHECK (customer_count >= 0),
    seller_count INTEGER NOT NULL DEFAULT 0 CHECK (seller_count >= 0),
    is_capital BOOLEAN NOT NULL DEFAULT FALSE,
    dataset_version TEXT NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'utc'),
    PRIMARY KEY (city_norm, state_code)
);

CREATE INDEX IF NOT EXISTS idx_city_ref_state_code
    ON gold.city_ref (state_code);

CREATE INDEX IF NOT EXISTS idx_city_ref_city_norm_trgm
    ON gold.city_ref USING GIN (city_norm gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_state_ref_name_norm_trgm
    ON gold.state_ref USING GIN (state_name_norm gin_trgm_ops);

GRANT SELECT ON gold.state_ref, gold.city_ref TO agent_reader;
