import csv
import logging
import os

from pendulum import DateTime
from airflow.providers.postgres.hooks.postgres import PostgresHook

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

SOURCE_CONN_ID = 'postgres_source_conn'
DW_CONN_ID = 'postgres_dw_conn'
BASE_OUTPUT_PATH = '/opt/airflow/output'

def _get_output_path(source_name: str, exec_date: DateTime) -> str:
    return os.path.join(BASE_OUTPUT_PATH, exec_date.strftime('%Y-%m-%d'), source_name)

def extract_sql_data(execution_date: DateTime) -> str:
    output_path = _get_output_path('postgres', execution_date)
    
    logging.info(f"Iniciando extração de dados SQL para a data {execution_date.to_date_string()}.")
    logging.info(f"Caminho de saída: {output_path}")

    if os.path.exists(output_path) and os.listdir(output_path):
        logging.info(f"Diretório de saída '{output_path}' já existe e não está vazio. Pulando extração.")
        return output_path
    
    os.makedirs(output_path, exist_ok=True)

    try:
        pg_hook = PostgresHook(postgres_conn_id=SOURCE_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        cursor.execute("SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = 'public'")
        tables = [row[0] for row in cursor.fetchall()]
        logging.info(f"Tabelas encontradas: {tables}")

        for table_name in tables:
            file_path = os.path.join(output_path, f"{table_name}.csv")
            logging.info(f"Extraindo dados da tabela '{table_name}' para '{file_path}'...")
            with open(file_path, 'w', newline='', encoding='utf-8') as f:
                sql_query = f"COPY (SELECT * FROM {table_name}) TO STDOUT WITH CSV HEADER"
                pg_hook.copy_expert(sql=sql_query, filename=f.name)
            logging.info(f"Extração da tabela '{table_name}' concluída com sucesso.")

        cursor.close()
        conn.close()
        logging.info("Extração de dados SQL finalizada com sucesso.")
        return output_path
    
    except Exception as e:
        logging.error(f"Erro durante a extração de dados SQL: {e}")
        raise

def extract_csv_data(execution_date: DateTime) -> str:
    source_file_path = '/opt/airflow/data/transacoes.csv'
    output_path = _get_output_path('transacoes', execution_date)
    output_file = os.path.join(output_path, 'transacoes.csv')

    logging.info(f"Iniciando extração de dados CSV para a data {execution_date.to_date_string()}.")
    logging.info(f"Arquivo de origem: {source_file_path}")
    logging.info(f"Arquivo de saída: {output_file}")

    if os.path.exists(output_file):
        logging.info(f"Arquivo de saída '{output_file}' já existe. Pulando extração.")
        return output_path

    os.makedirs(output_path, exist_ok=True)
    
    try:
        with open(source_file_path, 'r', newline='', encoding='utf-8') as infile, \
             open(output_file, 'w', newline='', encoding='utf-8') as outfile:
            reader = csv.reader(infile)
            writer = csv.writer(outfile)
            header = next(reader)
            writer.writerow(header)
            for row in reader:
                writer.writerow(row)
        logging.info("Extração e limpeza de dados CSV concluída com sucesso.")
        return output_path
        
    except FileNotFoundError:
        logging.error(f"Arquivo de origem não encontrado em '{source_file_path}'.")
        raise
    except Exception as e:
        logging.error(f"Erro durante a extração de dados CSV: {e}")
        raise

def load_data_to_dw(execution_date_path: str):
    staging_area_path = os.path.join(BASE_OUTPUT_PATH, execution_date_path)
    logging.info(f"Iniciando carregamento de dados no DW a partir de '{staging_area_path}'.")

    TRUNCATE_ORDER = [
        "transacoes",
        "propostas_credito",
        "contas",
        "colaborador_agencia",
        "colaboradores",
        "clientes",
        "agencias"
    ]

    try:
        pg_hook = PostgresHook(postgres_conn_id=DW_CONN_ID)

        truncate_sql = "TRUNCATE TABLE " + ", ".join(TRUNCATE_ORDER) + " RESTART IDENTITY CASCADE;"
        logging.info(f"Executando: {truncate_sql}")
        pg_hook.run(truncate_sql)

        for source_folder in os.listdir(staging_area_path):
            source_path = os.path.join(staging_area_path, source_folder)
            if os.path.isdir(source_path):
                for filename in os.listdir(source_path):
                    if filename.endswith('.csv'):
                        table_name = os.path.splitext(filename)[0]
                        file_path = os.path.join(source_path, filename)
                        logging.info(f"Carregando arquivo '{file_path}' para a tabela '{table_name}'...")
                        copy_sql = f"COPY {table_name} FROM STDIN WITH CSV HEADER;"
                        pg_hook.copy_expert(sql=copy_sql, filename=file_path)
                        logging.info(f"Carregamento para a tabela '{table_name}' concluído.")
        
        logging.info("Carregamento de todos os dados para o Data Warehouse concluído com sucesso.")

    except Exception as e:
        logging.error(f"Erro durante o carregamento de dados para o DW: {e}")
        raise