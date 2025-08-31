\c banvic_dw

CREATE TYPE status_proposta AS ENUM (
    'Enviada',
    'Validação documentos',
    'Aprovada',
    'Reprovada',
    'Em análise'
);

CREATE TYPE tipo_agencia AS ENUM (
    'Digital',
    'Física'
);

CREATE TYPE tipo_cliente AS ENUM (
    'PF',
    'PJ'
);

-- Tabelas
CREATE TABLE agencias (
    cod_agencia       INTEGER PRIMARY KEY,
    nome              VARCHAR(255) NOT NULL,
    endereco          TEXT,
    cidade            VARCHAR(255),
    uf                CHAR(2),
    data_abertura     DATE,
    tipo_agencia      tipo_agencia
);

CREATE TABLE clientes (
    cod_cliente       INTEGER PRIMARY KEY,
    primeiro_nome     VARCHAR(255) NOT NULL,
    ultimo_nome       VARCHAR(255) NOT NULL,
    email             VARCHAR(255) NOT NULL,
    tipo_cliente      tipo_cliente,
    data_inclusao     TIMESTAMPTZ,
    cpfcnpj           VARCHAR(18) NOT NULL,
    data_nascimento   DATE,
    endereco          TEXT,
    cep               VARCHAR(9)
);

CREATE TABLE colaboradores (
    cod_colaborador   INTEGER PRIMARY KEY,
    primeiro_nome     VARCHAR(255) NOT NULL,
    ultimo_nome       VARCHAR(255) NOT NULL,
    email             VARCHAR(255) NOT NULL,
    cpf               VARCHAR(14) NOT NULL,
    data_nascimento   DATE,
    endereco          TEXT,
    cep               VARCHAR(9)
);

CREATE TABLE colaborador_agencia (
    cod_colaborador   INTEGER NOT NULL,
    cod_agencia       INTEGER NOT NULL,
    PRIMARY KEY (cod_colaborador, cod_agencia),
    FOREIGN KEY (cod_colaborador) REFERENCES colaboradores(cod_colaborador),
    FOREIGN KEY (cod_agencia)     REFERENCES agencias(cod_agencia)
);

CREATE TABLE contas (
    num_conta              BIGINT PRIMARY KEY,
    cod_cliente            INTEGER REFERENCES clientes(cod_cliente),
    cod_agencia            INTEGER REFERENCES agencias(cod_agencia),
    cod_colaborador        INTEGER REFERENCES colaboradores(cod_colaborador),
    tipo_conta             tipo_cliente,
    data_abertura          TIMESTAMPTZ,
    saldo_total            NUMERIC(15,2),
    saldo_disponivel       NUMERIC(15,2),
    data_ultimo_lancamento TIMESTAMPTZ
);

CREATE TABLE transacoes (
    cod_transacao    INTEGER PRIMARY KEY,
    num_conta        BIGINT REFERENCES contas(num_conta),
    data_transacao   TIMESTAMPTZ,
    nome_transacao   VARCHAR(255),
    valor_transacao  NUMERIC(15,2)
);

CREATE TABLE propostas_credito (
    cod_proposta        INTEGER PRIMARY KEY,
    cod_cliente         INTEGER REFERENCES clientes(cod_cliente),
    cod_colaborador     INTEGER REFERENCES colaboradores(cod_colaborador),
    data_entrada_proposta TIMESTAMPTZ,
    taxa_juros_mensal   NUMERIC(5,4),
    valor_proposta      NUMERIC(15,2),
    valor_financiamento NUMERIC(15,2),
    valor_entrada       NUMERIC(15,2),
    valor_prestacao     NUMERIC(15,2),
    quantidade_parcelas INTEGER,
    carencia            INTEGER,
    status_proposta     status_proposta
);
