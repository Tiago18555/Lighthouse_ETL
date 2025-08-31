# Desafio de Engenharia de Dados - BanVic

Este projeto foi desenvolvido como parte do desafio de Engenharia de Dados do BanVic.

## 1. Objetivo do projeto

O objetivo é implementar um pipeline de dados (ETL) para extrair informações de um banco de dados PostgreSQL e de um arquivo CSV, realizar transformações e carregar os dados em um Data Warehouse central.

### Tecnologias utilizadas
- **Docker e Docker Compose:** Para garantir portabilidade e padronização do ambiente.  
- **Apache Airflow:** Responsável pela orquestração do pipeline, agendamento e execução das tarefas.  
- **PostgreSQL:** Utilizado tanto como banco de origem quanto como Data Warehouse.  
- **Python:** Implementação da lógica de ETL, utilizando processamento linha a linha sem bibliotecas pesadas, visando eficiência de memória.  

### Validação de qualidade
Antes de carregar os dados no Data Warehouse, o pipeline executa verificações de qualidade, como:
- Duplicidade de chaves primárias.  
- Presença de valores nulos em campos obrigatórios.  

Se algum problema for detectado, a execução é interrompida, garantindo que apenas dados consistentes sejam carregados.

## 2. Como executar o projeto

### Pré-requisitos
- **Docker**  
- **Docker Compose**

### Passo 1: Clonar o repositório
```sh
git clone https://... /c/Development/Projects/indicium/LH_DE_TIAGO
```

### Passo 2: Subir os contêineres
```sh
cd C:\Development\Projects\indicium\LH_DE_TIAGO
docker-compose up --build -d
```
Na primeira execução, as imagens serão baixadas e configuradas.

### Passo 3: Acessar o Airflow
Abra o navegador em [http://localhost:8080](http://localhost:8080).

- **Usuário:** `admin`  
- **Senha:** `admin`

### Passo 4: Executar a DAG
1. Ative a DAG `banvic_etl_pipeline` no Airflow.  
2. Clique em *Trigger DAG* para iniciar a execução.  

## 3. Validação da execução

### Arquivos de saída
Os arquivos processados são armazenados na pasta `output/`, organizados por data de execução.

### Verificação no Data Warehouse
Para acessar o banco do DW:
```sh
docker-compose exec postgres-dw psql -U data_warehouse -d banvic_dw
```

Exemplos de consultas:
```sql
-- Quantidade de clientes carregados
SELECT COUNT(*) FROM clientes;

-- Quantidade de transações
SELECT COUNT(*) FROM transacoes;

-- Amostra de contas
SELECT * FROM contas LIMIT 10;
```

Para sair do `psql`:
```
\q
```