"""Ouro: tabelas agregadas, prontas para consumo."""

import logging

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from lakehouse_cnpj import prata
from lakehouse_cnpj.armazenamento import Lago, publicar

log = logging.getLogger(__name__)
TABELAS = ("estabelecimentos_ativos", "movimento_mensal", "coorte_abertura", "perfil_socios")


def _somar(tabela: pa.Table, chaves: list[str], medidas: list[str]) -> pa.Table:
    """Agrega e devolve as medidas com o nome original; serve para parciais e total."""
    resultado = tabela.group_by(chaves).aggregate([(m, "sum") for m in medidas])
    return resultado.select([*chaves, *(f"{m}_sum" for m in medidas)]).rename_columns(
        [*chaves, *medidas]
    )


def _maiores_primeiro(tabela: pa.Table, chaves: list[str]) -> pa.Table:
    """Ordena por quantidade e desempata pelas chaves, para a saída ser sempre igual."""
    return tabela.sort_by([("quantidade", "descending"), *((c, "ascending") for c in chaves)])


def _um(tabela: pa.Table, nome: str = "quantidade") -> pa.Table:
    return tabela.append_column(nome, pa.repeat(pa.scalar(1, pa.int64()), len(tabela)))


def _prefixo(coluna, tamanho: int):
    return pc.utf8_slice_codeunits(coluna.cast(pa.string()), 0, tamanho)


CHAVES_ATIVOS = ["uf", "municipio", "cnae_principal", "porte", "mei"]


def _ativos(lago: Lago, est: pa.Table, bucket: str) -> pa.Table:
    ativos = est.filter(pc.equal(est["situacao"], "ATIVA"))
    empresas = prata.ler_bucket(lago, "empresas", bucket, ["cnpj_basico", "porte"])
    simples = prata.ler_bucket(lago, "simples", bucket, ["cnpj_basico", "mei"])
    unido = ativos.join(empresas, "cnpj_basico").join(simples, "cnpj_basico")
    # Quem não aparece no arquivo do Simples nunca optou, logo não é MEI.
    mei = pc.fill_null(unido["mei"], False)
    unido = unido.set_column(unido.schema.get_field_index("mei"), "mei", mei)
    return _somar(_um(unido), CHAVES_ATIVOS, ["quantidade"])


def _movimento(est: pa.Table) -> pa.Table:
    baixas = est.filter(pc.equal(est["situacao"], "BAIXADA"))
    partes = []
    for origem, coluna, abre in ((est, "data_inicio", 1), (baixas, "data_situacao", 0)):
        origem = origem.filter(pc.is_valid(origem[coluna]))
        n = len(origem)
        partes.append(pa.table({
            "mes": _prefixo(origem[coluna], 7),
            "uf": origem["uf"],
            "aberturas": pa.repeat(pa.scalar(abre, pa.int64()), n),
            "baixas": pa.repeat(pa.scalar(1 - abre, pa.int64()), n),
        }))
    return _somar(pa.concat_tables(partes), ["mes", "uf"], ["aberturas", "baixas"])


def _coorte(est: pa.Table) -> pa.Table:
    est = est.filter(pc.is_valid(est["data_inicio"]))
    ativa = pc.fill_null(pc.equal(est["situacao"], "ATIVA"), False)
    base = pa.table({"ano": _prefixo(est["data_inicio"], 4), "ativos": ativa.cast(pa.int64())})
    return _somar(_um(base, "abertos"), ["ano"], ["abertos", "ativos"])


def _dimensao(lago: Lago, tabela: str, chave: str, nome: str) -> pa.Table:
    dados = ds.dataset(lago.particao("bronze", tabela), format="parquet").to_table()
    return dados.rename_columns([chave, nome])


def executar(lago: Lago) -> None:
    partes: dict[str, list[pa.Table]] = {t: [] for t in TABELAS}
    colunas = [
        "cnpj_basico", "situacao", "data_situacao", "data_inicio", "cnae_principal", "uf",
        "municipio",
    ]
    for bucket in prata.buckets(lago):
        est = prata.ler_bucket(lago, "estabelecimentos", bucket, colunas)
        soc = prata.ler_bucket(lago, "socios", bucket, ["tipo_socio", "faixa_etaria"])
        partes["estabelecimentos_ativos"].append(_ativos(lago, est, bucket))
        partes["movimento_mensal"].append(_movimento(est))
        partes["coorte_abertura"].append(_coorte(est))
        partes["perfil_socios"].append(
            _somar(_um(soc), ["tipo_socio", "faixa_etaria"], ["quantidade"])
        )

    juntas = {nome: pa.concat_tables(lista) for nome, lista in partes.items()}
    ativos = _somar(juntas["estabelecimentos_ativos"], CHAVES_ATIVOS, ["quantidade"])
    ativos = ativos.join(
        _dimensao(lago, "municipios", "municipio", "nome_municipio"), "municipio"
    ).join(_dimensao(lago, "cnaes", "cnae_principal", "descricao_cnae"), "cnae_principal")

    movimento = _somar(juntas["movimento_mensal"], ["mes", "uf"], ["aberturas", "baixas"])
    movimento = movimento.append_column(
        "saldo", pc.subtract(movimento["aberturas"], movimento["baixas"])
    )
    coorte = _somar(juntas["coorte_abertura"], ["ano"], ["abertos", "ativos"])
    proporcao = pc.divide(coorte["ativos"].cast(pa.float64()), coorte["abertos"])
    coorte = coorte.append_column("proporcao_ativa", proporcao)
    socios = _somar(juntas["perfil_socios"], ["tipo_socio", "faixa_etaria"], ["quantidade"])

    finais = {
        "estabelecimentos_ativos": _maiores_primeiro(ativos, CHAVES_ATIVOS),
        "movimento_mensal": movimento.sort_by([("mes", "ascending"), ("uf", "ascending")]),
        "coorte_abertura": coorte.sort_by("ano"),
        "perfil_socios": _maiores_primeiro(socios, ["tipo_socio", "faixa_etaria"]),
    }
    for nome, tabela in finais.items():
        with publicar(lago.particao("ouro", nome)) as pasta:
            pq.write_table(tabela, pasta / "dados.parquet", compression="zstd")
        log.info("ouro.%s: %d linhas", nome, len(tabela))


def ler(lago: Lago, tabela: str) -> pa.Table:
    return ds.dataset(lago.particao("ouro", tabela), format="parquet").to_table()
