"""Pipeline completo sobre uma base pequena, escrita à mão, com resultado conhecido."""

import pyarrow.dataset as ds
import pytest

from lakehouse_cnpj import bronze, ouro, prata, qualidade, sintetico
from lakehouse_cnpj.armazenamento import Lago
from lakehouse_cnpj.cnpj import calcular_dv
from lakehouse_cnpj.layout import COLUNAS, COLUNAS_PESSOAIS


def est(basico, situacao="02", data_situacao="20200110", inicio="20200110", dv=None):
    base = f"{basico}0001"
    linha = dict.fromkeys(COLUNAS["estabelecimentos"], "")
    linha |= {
        "cnpj_basico": basico, "cnpj_ordem": "0001", "cnpj_dv": dv or calcular_dv(base),
        "matriz_filial": "1", "situacao_cadastral": situacao, "data_situacao": data_situacao,
        "data_inicio": inicio, "cnae_principal": "6201501", "uf": "SP", "municipio": "7107",
        "email": "contato@example.com",
    }
    return list(linha.values())


def emp(basico):
    return [basico, "EMPRESA FICTÍCIA; LTDA", "2062", "49", "1000,00", "01", ""]


@pytest.fixture
def lago(tmp_path):
    lago = Lago(tmp_path, "2026-01")
    escrever(lago)
    return lago


def escrever(lago, estabelecimentos=None, empresas=None):
    sintetico._zip(lago, "Empresas0", empresas or [emp("90000001"), emp("90000012"),
                                                  emp("A000000B")])
    sintetico._zip(lago, "Estabelecimentos0", estabelecimentos or [
        est("90000001"),
        est("90000012", "08", "20210315"),
        est("A000000B", inicio="20210301"),
    ])
    sintetico._zip(lago, "Simples", [["90000001", "S", "20200110", "", "S", "20200110", ""]])
    sintetico._zip(lago, "Socios0", [[
        "90000012", "2", "NOME SECRETO", "***123456**", "49", "20200110", "", "***654321**",
        "REPRESENTANTE SECRETO", "00", "5",
    ]])
    sintetico._zip(lago, "Cnaes", [["6201501", "Desenvolvimento"]])
    sintetico._zip(lago, "Municipios", [["7107", "SÃO PAULO"]])


def executar(lago, limite=qualidade.LIMITE_PADRAO):
    bronze.executar(lago)
    prata.executar(lago)
    qualidade.executar(lago, limite)
    ouro.executar(lago)


def test_resultados_da_ouro(lago):
    executar(lago)
    ativos = ouro.ler(lago, "estabelecimentos_ativos").to_pylist()
    assert {(a["mei"], a["quantidade"]) for a in ativos} == {(True, 1), (False, 1)}
    assert {a["nome_municipio"] for a in ativos} == {"SÃO PAULO"}
    assert ouro.ler(lago, "movimento_mensal").to_pylist() == [
        {"mes": "2020-01", "uf": "SP", "aberturas": 2, "baixas": 0, "saldo": 2},
        {"mes": "2021-03", "uf": "SP", "aberturas": 1, "baixas": 1, "saldo": 0},
    ]
    assert ouro.ler(lago, "coorte_abertura").to_pylist() == [
        {"ano": "2020", "abertos": 2, "ativos": 1, "proporcao_ativa": 0.5},
        {"ano": "2021", "abertos": 1, "ativos": 1, "proporcao_ativa": 1.0},
    ]
    assert ouro.ler(lago, "perfil_socios").to_pylist() == [
        {"tipo_socio": "PESSOA FISICA", "faixa_etaria": "41-50", "quantidade": 1}
    ]


def test_reexecucao_nao_duplica_e_bronze_so_refaz_se_mudar(lago, caplog):
    caplog.set_level("INFO")
    executar(lago)
    antes = {t: ouro.ler(lago, t) for t in ouro.TABELAS}
    caplog.clear()
    executar(lago)
    assert caplog.text.count("pulando") == len(COLUNAS)
    assert all(ouro.ler(lago, t).equals(antes[t]) for t in ouro.TABELAS)

    caplog.clear()
    escrever(lago, estabelecimentos=[est("90000001")])
    executar(lago)
    assert caplog.text.count("pulando") == len(COLUNAS) - 1
    assert prata.contar(lago, "prata", "estabelecimentos") == 1


def test_zip_sintetico_nao_depende_da_hora(lago, monkeypatch):
    caminho = lago.entrada / "Empresas0.zip"
    antes = caminho.read_bytes()
    monkeypatch.setattr("time.time", lambda: 2_000_000_000.0)
    escrever(lago)
    assert caminho.read_bytes() == antes


def test_competencias_ficam_isoladas(lago):
    executar(lago)
    outra = Lago(lago.raiz, "2026-02")
    escrever(outra, estabelecimentos=[est("90000001")])
    executar(outra)
    assert prata.contar(lago, "prata", "estabelecimentos") == 3
    assert prata.contar(outra, "prata", "estabelecimentos") == 1


def test_cnpj_invalido_vai_para_rejeitados(lago):
    escrever(lago, estabelecimentos=[est("90000001"), est("90000012", dv="00")])
    executar(lago, limite=0.5)
    assert prata.contar(lago, "prata", "estabelecimentos") == 1
    assert prata.contar(lago, "prata", prata.REJEITADOS) == 1


@pytest.mark.parametrize(
    ("dados", "verificacao"),
    [
        ({"estabelecimentos": [est("90000001"), est("90000001")]}, "cnpj_duplicado"),
        ({"empresas": [emp("90000001"), emp("90000001")]}, "empresa_duplicada"),
        ({"empresas": [emp("90000001")]}, "fracao_sem_empresa"),
        (
            {"empresas": [emp("90000001"), emp("90000012"), emp("A000000B"), emp("123")]},
            "fracao_cnpj_basico_invalido",
        ),
        ({"estabelecimentos": [est("90000001", dv="00")]}, "fracao_cnpj_invalido"),
        ({"estabelecimentos": [est("90000001", dv="00")]}, "sem_estabelecimentos"),
        ({"estabelecimentos": [est("90000001", "99")]}, "fracao_situacao_desconhecida"),
        ({"estabelecimentos": [est("90000001"), ["curta", "demais"]]}, "fracao_malformada"),
    ],
)
def test_qualidade_bloqueia_a_ouro(lago, dados, verificacao):
    escrever(lago, **dados)
    with pytest.raises(qualidade.QualidadeInsuficiente, match=verificacao):
        executar(lago)
    assert not lago.particao("ouro", "coorte_abertura").exists()


def test_dados_pessoais_nao_entram_no_lakehouse(lago):
    executar(lago)
    for tabela, pessoais in COLUNAS_PESSOAIS.items():
        esquema = ds.dataset(lago.particao("bronze", tabela), format="parquet").schema
        assert not pessoais & set(esquema.names)


def test_arquivo_faltando(lago):
    (lago.entrada / "Simples.zip").unlink()
    with pytest.raises(FileNotFoundError, match="simples"):
        bronze.executar(lago)


def test_base_sintetica_completa(tmp_path):
    lago = Lago(tmp_path, "2026-01")
    sintetico.gerar(lago, empresas=2_000)
    executar(lago)
    abertos = sum(ouro.ler(lago, "coorte_abertura")["abertos"].to_pylist())
    assert abertos == prata.contar(lago, "prata", "estabelecimentos") > 2_000
