import csv
import logging
import os

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

BASE_STAGING_PATH = '/opt/airflow/output'

class DataQualityError(Exception):
    pass

def check_file_existence_and_size(file_path: str):
    if not os.path.exists(file_path):
        raise DataQualityError(f"Arquivo não encontrado: {file_path}")
    if os.path.getsize(file_path) == 0:
        raise DataQualityError(f"Arquivo está vazio: {file_path}")
    logging.info(f"✓ Check de existência e tamanho OK para: {os.path.basename(file_path)}")

def check_primary_key_uniqueness(file_path: str, pk_column: str):
    seen_keys = set()
    with open(file_path, 'r', newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            key = row.get(pk_column)
            if key in seen_keys:
                raise DataQualityError(f"Chave primária duplicada encontrada em {os.path.basename(file_path)}: '{key}'")
            seen_keys.add(key)
    logging.info(f"✓ Check de unicidade de PK ({pk_column}) OK para: {os.path.basename(file_path)}")

def check_not_null_values(file_path: str, not_null_columns: list[str]):
    with open(file_path, 'r', newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader, 1):
            for col in not_null_columns:
                if not row.get(col):
                    raise DataQualityError(f"Valor nulo/vazio encontrado em {os.path.basename(file_path)}, linha {i}, coluna '{col}'")
    logging.info(f"✓ Check de não-nulidade {not_null_columns} OK para: {os.path.basename(file_path)}")

def run_quality_checks(execution_date_path: str):
    staging_path = os.path.join(BASE_STAGING_PATH, execution_date_path)
    logging.info(f"Iniciando verificações de qualidade de dados em: {staging_path}")

    quality_tests = {
        'postgres/clientes.csv': [
            {'check': check_primary_key_uniqueness, 'params': {'pk_column': 'cod_cliente'}},
            {'check': check_not_null_values, 'params': {'not_null_columns': ['primeiro_nome', 'ultimo_nome', 'email', 'cpfcnpj', 'data_nascimento', 'cep']}}
        ],
        'postgres/contas.csv': [
            {'check': check_primary_key_uniqueness, 'params': {'pk_column': 'num_conta'}},
            {'check': check_not_null_values, 'params': {'not_null_columns': ['cod_cliente', 'cod_agencia']}}
        ],
        'transacoes/transacoes.csv': [
            {'check': check_primary_key_uniqueness, 'params': {'pk_column': 'cod_transacao'}},
            {'check': check_not_null_values, 'params': {'not_null_columns': ['num_conta', 'data_transacao', 'valor_transacao']}}
        ]
    }

    try:
        for relative_path, tests in quality_tests.items():
            full_path = os.path.join(staging_path, relative_path)

            check_file_existence_and_size(full_path)

            for test in tests:
                test['check'](file_path=full_path, **test['params'])

        logging.info("Todas as verificações de qualidade de dados foram concluídas com sucesso.")

    except DataQualityError as e:
        logging.error(f"FALHA NA QUALIDADE DOS DADOS: {e}")
        raise
    except Exception as e:
        logging.error(f"Erro inesperado durante as verificações de qualidade: {e}")
        raise