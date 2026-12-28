"""Linha de comando do pipeline."""

import argparse
import logging
import sys
import time
from pathlib import Path

from lakehouse_cnpj import bronze, ouro, prata, qualidade, sintetico
from lakehouse_cnpj.armazenamento import Lago


def _inteiro_positivo(texto: str) -> int:
    try:
        valor = int(texto)
    except ValueError:
        raise argparse.ArgumentTypeError(f"esperado um inteiro, recebido {texto!r}") from None
    if valor < 1:
        raise argparse.ArgumentTypeError(f"deve ser >= 1, recebido {valor}")
    return valor


def _mostrar(lago: Lago, linhas: int = 5) -> None:
    for nome in ouro.TABELAS:
        tabela = ouro.ler(lago, nome)
        print(f"\n{nome} ({len(tabela)} linhas)")
        print(" | ".join(tabela.column_names))
        for linha in tabela.slice(0, linhas).to_pylist():
            print(" | ".join(f"{v:.3f}" if isinstance(v, float) else str(v)
                             for v in linha.values()))


def main(argumentos: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="lakehouse-cnpj")
    parser.add_argument("comando", choices=["gerar", "executar", "mostrar"])
    parser.add_argument("--competencia", required=True, help="mês dos dados, AAAA-MM")
    parser.add_argument("--dados", type=Path, default=Path("data"), help="raiz do lakehouse")
    parser.add_argument(
        "--empresas", type=_inteiro_positivo, default=5_000, help="tamanho da base fictícia"
    )
    parser.add_argument("--forcar", action="store_true", help="refaz a bronze mesmo sem mudança")
    args = parser.parse_args(argumentos)
    for saida in (sys.stdout, sys.stderr):  # o console do Windows nem sempre usa UTF-8
        if hasattr(saida, "reconfigure"):
            saida.reconfigure(encoding="utf-8")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    try:
        lago = Lago(args.dados, args.competencia)
        if args.comando == "gerar":
            if lago.entrada.exists() and any(lago.entrada.iterdir()):
                raise FileExistsError(f"{lago.entrada} já tem arquivos; apague-os antes de gerar")
            sintetico.gerar(lago, args.empresas)
        elif args.comando == "executar":
            inicio = time.perf_counter()
            bronze.executar(lago, args.forcar)
            prata.executar(lago)
            qualidade.executar(lago)
            ouro.executar(lago)
            logging.info("concluído em %.1f s", time.perf_counter() - inicio)
        else:
            _mostrar(lago)
    except (ValueError, OSError, qualidade.QualidadeInsuficiente) as erro:
        logging.error("%s", erro)
        return 1
    return 0
