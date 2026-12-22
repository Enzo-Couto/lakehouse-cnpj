"""Prata: tipos, domínios e validação, com dados divididos em buckets por CNPJ básico.

O bucket é o último caractere do CNPJ básico. Todas as tabelas usam a mesma regra, então
a ouro faz cada join bucket a bucket, sem carregar a base inteira na memória.
"""

import logging
from collections.abc import Callable, Iterator
from datetime import date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from lakehouse_cnpj import cnpj
from lakehouse_cnpj.armazenamento import Lago, publicar
from lakehouse_cnpj.layout import FAIXA_ETARIA, PORTE, SITUACAO, TIPO_SOCIO

log = logging.getLogger(__name__)

ESQUEMAS = {
    "empresas": pa.schema([
        ("cnpj_basico", pa.string()), ("natureza_juridica", pa.string()),
        ("capital_social", pa.decimal128(20, 2)), ("porte", pa.string()),
    ]),
    "estabelecimentos": pa.schema([
        ("cnpj", pa.string()), ("cnpj_basico", pa.string()), ("matriz", pa.bool_()),
        ("situacao", pa.string()), ("data_situacao", pa.date32()), ("data_inicio", pa.date32()),
        ("cnae_principal", pa.string()), ("uf", pa.string()), ("municipio", pa.string()),
    ]),
    "simples": pa.schema([
        ("cnpj_basico", pa.string()), ("simples", pa.bool_()), ("mei", pa.bool_()),
    ]),
    "socios": pa.schema([
        ("cnpj_basico", pa.string()), ("tipo_socio", pa.string()),
        ("faixa_etaria", pa.string()), ("data_entrada", pa.date32()),
    ]),
}
REJEITADOS = "estabelecimentos_rejeitados"
_BUCKET = pa.field("bucket", pa.string())


def _data(texto: str | None) -> date | None:
    try:
        return datetime.strptime(texto or "", "%Y%m%d").date()
    except ValueError:
        return None


def datas(coluna: pa.Array) -> pa.Array:
    """AAAAMMDD para data; zeros e datas impossíveis viram nulo.

    Converte só os valores distintos: são poucos milhares, mesmo com milhões de linhas.
    """
    codificada = coluna.dictionary_encode()
    valores = pa.array([_data(v) for v in codificada.dictionary.to_pylist()], pa.date32())
    return valores.take(codificada.indices)


def _traduzir(coluna: pa.Array, dominio: dict[str, str]) -> pa.Array:
    """Troca código por descrição; código fora do domínio vira nulo."""
    largura = len(next(iter(dominio)))
    codigos = pc.utf8_lpad(coluna, largura, "0")
    posicoes = pc.index_in(codigos, value_set=pa.array(list(dominio)))
    return pa.array(list(dominio.values())).take(posicoes)


def _capital(coluna: pa.Array) -> pa.Array:
    valido = pc.match_substring_regex(coluna, r"^\d{1,18}(,\d{1,2})?$")
    limpo = pc.if_else(valido, pc.replace_substring(coluna, ",", "."), pa.scalar(None, pa.string()))
    return limpo.cast(pa.decimal128(20, 2))


def _empresas(b: pa.RecordBatch) -> list[pa.Array]:
    return [
        b["cnpj_basico"], b["natureza_juridica"], _capital(b["capital_social"]),
        _traduzir(b["porte"], PORTE),
    ]


def _numero_completo(b: pa.RecordBatch) -> pa.Array:
    return pc.binary_join_element_wise(b["cnpj_basico"], b["cnpj_ordem"], b["cnpj_dv"], "")


def _estabelecimentos(b: pa.RecordBatch) -> list[pa.Array]:
    return [
        _numero_completo(b), b["cnpj_basico"], pc.equal(b["matriz_filial"], "1"),
        _traduzir(b["situacao_cadastral"], SITUACAO), datas(b["data_situacao"]),
        datas(b["data_inicio"]), b["cnae_principal"], b["uf"], b["municipio"],
    ]


def _simples(b: pa.RecordBatch) -> list[pa.Array]:
    return [b["cnpj_basico"], pc.equal(b["opcao_simples"], "S"), pc.equal(b["opcao_mei"], "S")]


def _socios(b: pa.RecordBatch) -> list[pa.Array]:
    return [
        b["cnpj_basico"], _traduzir(b["tipo_socio"], TIPO_SOCIO),
        _traduzir(b["faixa_etaria"], FAIXA_ETARIA), datas(b["data_entrada"]),
    ]


TRANSFORMACOES: dict[str, Callable[[pa.RecordBatch], list[pa.Array]]] = {
    "empresas": _empresas,
    "estabelecimentos": _estabelecimentos,
    "simples": _simples,
    "socios": _socios,
}


def _gravar(lotes: Iterator[pa.RecordBatch], esquema: pa.Schema, pasta: Path) -> None:
    ds.write_dataset(
        lotes, pasta, schema=esquema.append(_BUCKET), format="parquet",
        partitioning=ds.partitioning(pa.schema([_BUCKET]), flavor="hive"),
        file_options=ds.ParquetFileFormat().make_write_options(compression="zstd"),
        existing_data_behavior="overwrite_or_ignore",
        min_rows_per_group=100_000, max_rows_per_group=1_000_000,
    )


def _processar(lago: Lago, tabela: str) -> None:
    esquema = ESQUEMAS[tabela]
    origem = ds.dataset(lago.particao("bronze", tabela), format="parquet")

    def lotes() -> Iterator[pa.RecordBatch]:
        for lote in origem.to_batches():
            if tabela == "estabelecimentos":
                lote = lote.filter(cnpj.validos(_numero_completo(lote)))
            else:
                lote = lote.filter(
                    pc.match_substring_regex(lote["cnpj_basico"], "^[0-9A-Z]{8}$")
                )
            if lote.num_rows:
                bucket = pc.utf8_slice_codeunits(lote["cnpj_basico"], 7, 8)
                colunas = [*TRANSFORMACOES[tabela](lote), bucket]
                yield pa.RecordBatch.from_arrays(colunas, schema=esquema.append(_BUCKET))

    with publicar(lago.particao("prata", tabela)) as pasta:
        _gravar(lotes(), esquema, pasta)
    log.info("prata.%s: %d linhas", tabela, contar(lago, "prata", tabela))


def _separar_rejeitados(lago: Lago) -> None:
    """Guarda os estabelecimentos de CNPJ inválido para investigação."""
    origem = ds.dataset(lago.particao("bronze", "estabelecimentos"), format="parquet")

    def lotes() -> Iterator[pa.RecordBatch]:
        for lote in origem.to_batches():
            yield lote.filter(pc.invert(cnpj.validos(_numero_completo(lote))))

    with publicar(lago.particao("prata", REJEITADOS)) as pasta:
        ds.write_dataset(lotes(), pasta, schema=origem.schema, format="parquet")
    log.info("prata.%s: %d linhas", REJEITADOS, contar(lago, "prata", REJEITADOS))


def contar(lago: Lago, camada: str, tabela: str) -> int:
    return ds.dataset(lago.particao(camada, tabela), format="parquet").count_rows()


def buckets(lago: Lago) -> list[str]:
    pasta = lago.particao("prata", "estabelecimentos")
    return sorted(p.name.removeprefix("bucket=") for p in pasta.glob("bucket=*"))


def ler_bucket(lago: Lago, tabela: str, bucket: str, colunas: list[str]) -> pa.Table:
    pasta = lago.particao("prata", tabela) / f"bucket={bucket}"
    if not pasta.exists():
        return ESQUEMAS[tabela].empty_table().select(colunas)
    return ds.dataset(pasta, format="parquet", schema=ESQUEMAS[tabela]).to_table(columns=colunas)


def executar(lago: Lago) -> None:
    for tabela in TRANSFORMACOES:
        _processar(lago, tabela)
    _separar_rejeitados(lago)
