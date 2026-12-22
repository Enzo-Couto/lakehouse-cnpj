"""Layout dos arquivos, na ordem do documento oficial da Receita Federal.

Fonte: https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf
"""

COLUNAS: dict[str, list[str]] = {
    "empresas": [
        "cnpj_basico", "razao_social", "natureza_juridica", "qualificacao_responsavel",
        "capital_social", "porte", "ente_federativo",
    ],
    "estabelecimentos": [
        "cnpj_basico", "cnpj_ordem", "cnpj_dv", "matriz_filial", "nome_fantasia",
        "situacao_cadastral", "data_situacao", "motivo_situacao", "cidade_exterior", "pais",
        "data_inicio", "cnae_principal", "cnae_secundaria", "tipo_logradouro", "logradouro",
        "numero", "complemento", "bairro", "cep", "uf", "municipio", "ddd_1", "telefone_1",
        "ddd_2", "telefone_2", "ddd_fax", "fax", "email", "situacao_especial",
        "data_situacao_especial",
    ],
    "simples": [
        "cnpj_basico", "opcao_simples", "data_opcao_simples", "data_exclusao_simples",
        "opcao_mei", "data_opcao_mei", "data_exclusao_mei",
    ],
    "socios": [
        "cnpj_basico", "tipo_socio", "nome_socio", "documento_socio", "qualificacao_socio",
        "data_entrada", "pais", "documento_representante", "nome_representante",
        "qualificacao_representante", "faixa_etaria",
    ],
    "cnaes": ["codigo", "descricao"],
    "municipios": ["codigo", "descricao"],
}

# Dados pessoais e de contato não entram no lakehouse, nem na bronze.
COLUNAS_PESSOAIS: dict[str, set[str]] = {
    "estabelecimentos": {
        "ddd_1", "telefone_1", "ddd_2", "telefone_2", "ddd_fax", "fax", "email",
        "tipo_logradouro", "logradouro", "numero", "complemento",
    },
    # A razão social de MEI costuma trazer o nome do titular.
    "empresas": {"razao_social"},
    "socios": {
        "nome_socio", "documento_socio", "documento_representante", "nome_representante",
    },
}

PORTE = {
    "00": "NAO INFORMADO", "01": "MICRO EMPRESA", "03": "EMPRESA DE PEQUENO PORTE", "05": "DEMAIS",
}
SITUACAO = {"01": "NULA", "02": "ATIVA", "03": "SUSPENSA", "04": "INAPTA", "08": "BAIXADA"}
TIPO_SOCIO = {"1": "PESSOA JURIDICA", "2": "PESSOA FISICA", "3": "ESTRANGEIRO"}
FAIXA_ETARIA = {
    "0": "NAO SE APLICA", "1": "0-12", "2": "13-20", "3": "21-30", "4": "31-40", "5": "41-50",
    "6": "51-60", "7": "61-70", "8": "71-80", "9": "80+",
}


def colunas_bronze(tabela: str) -> list[str]:
    pessoais = COLUNAS_PESSOAIS.get(tabela, set())
    return [c for c in COLUNAS[tabela] if c not in pessoais]
