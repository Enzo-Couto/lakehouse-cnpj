"""Bronze: ZIP/CSV da Receita para Parquet, com todos os campos como texto."""

import hashlib
import json
import logging
import zipfile
import zlib
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from lakehouse_cnpj.armazenamento import Lago, publicar
from lakehouse_cnpj.layout import COLUNAS, colunas_bronze

log = logging.getLogger(__name__)
MANIFESTO = "_manifesto.json"


def _sha256(caminho: Path) -> str:
    with caminho.open("rb") as arquivo:
        return hashlib.file_digest(arquivo, "sha256").hexdigest()


def ler_manifesto(lago: Lago, tabela: str) -> dict | None:
    caminho = lago.particao("bronze", tabela) / MANIFESTO
    return json.loads(caminho.read_text("utf-8")) if caminho.exists() else None


def _converter(origem, destino: Path, tabela: str) -> tuple[int, int]:
    malformadas = 0

    def ao_falhar(_linha) -> str:
        nonlocal malformadas
        malformadas += 1
        return "skip"

    colunas = colunas_bronze(tabela)
    leitor = pacsv.open_csv(
        origem,
        read_options=pacsv.ReadOptions(
            column_names=COLUNAS[tabela], encoding="latin1", block_size=16 << 20
        ),
        parse_options=pacsv.ParseOptions(delimiter=";", invalid_row_handler=ao_falhar),
        convert_options=pacsv.ConvertOptions(
            column_types={c: pa.string() for c in COLUNAS[tabela]},
            include_columns=colunas,
            null_values=[""],
            strings_can_be_null=True,
        ),
    )
    linhas = 0
    with leitor, pq.ParquetWriter(destino, leitor.schema, compression="zstd") as escritor:
        for lote in leitor:
            escritor.write_batch(lote)
            linhas += lote.num_rows
    return linhas, malformadas


def _extrair(caminho: Path, pasta: Path, tabela: str) -> tuple[int, int]:
    linhas = malformadas = 0
    try:
        with zipfile.ZipFile(caminho) as pacote:
            for i, membro in enumerate(pacote.infolist()):
                with pacote.open(membro) as origem:
                    lidas, ruins = _converter(
                        origem, pasta / f"{caminho.stem}-{i}.parquet", tabela
                    )
                linhas += lidas
                malformadas += ruins
    except (zipfile.BadZipFile, zlib.error, EOFError) as erro:
        raise ValueError(f"ZIP corrompido ou incompleto, baixe de novo: {caminho}") from erro
    return linhas, malformadas


def executar(lago: Lago, forcar: bool = False) -> None:
    arquivos = {
        t: sorted(p for p in lago.entrada.glob("*.zip") if p.name.lower().startswith(t))
        for t in COLUNAS
    }
    faltantes = [t for t, encontrados in arquivos.items() if not encontrados]
    if faltantes:
        raise FileNotFoundError(f"faltam ZIPs em {lago.entrada}: {', '.join(faltantes)}")

    for tabela, zips in arquivos.items():
        hashes = {z.name: _sha256(z) for z in zips}
        manifesto = ler_manifesto(lago, tabela)
        if not forcar and manifesto and manifesto["arquivos"] == hashes:
            log.info("bronze.%s: sem mudança na origem, pulando", tabela)
            continue
        linhas = malformadas = 0
        with publicar(lago.particao("bronze", tabela)) as pasta:
            for caminho in zips:
                lidas, ruins = _extrair(caminho, pasta, tabela)
                linhas += lidas
                malformadas += ruins
            conteudo = {"arquivos": hashes, "linhas": linhas, "malformadas": malformadas}
            (pasta / MANIFESTO).write_text(json.dumps(conteudo, indent=2), "utf-8")
        log.info("bronze.%s: %d linhas, %d malformadas", tabela, linhas, malformadas)
