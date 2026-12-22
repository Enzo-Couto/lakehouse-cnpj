"""Caminhos e publicação das partições em disco."""

import re
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Lago:
    raiz: Path
    competencia: str

    def __post_init__(self) -> None:
        if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", self.competencia):
            raise ValueError(f"competência inválida: {self.competencia!r} (use AAAA-MM)")

    @property
    def entrada(self) -> Path:
        return self.raiz / "landing" / self.competencia

    def particao(self, camada: str, tabela: str) -> Path:
        return self.raiz / camada / tabela / f"competencia={self.competencia}"


@contextmanager
def publicar(destino: Path) -> Iterator[Path]:
    """Grava em pasta temporária e só troca a partição se tudo der certo.

    Uma falha durante a escrita deixa a versão anterior intacta. A troca usa dois
    renames, portanto um leitor concorrente pode não achar a partição por um instante.
    """
    temporario = destino.with_name(f"_tmp-{destino.name}")
    anterior = destino.with_name(f"_old-{destino.name}")
    shutil.rmtree(temporario, ignore_errors=True)
    # Se o processo caiu entre os dois renames, a única cópia boa está em `anterior`.
    if anterior.exists():
        if destino.exists():
            shutil.rmtree(anterior)
        else:
            anterior.rename(destino)
    temporario.mkdir(parents=True)
    try:
        yield temporario
    except BaseException:
        shutil.rmtree(temporario, ignore_errors=True)
        raise
    if destino.exists():
        destino.rename(anterior)
    temporario.rename(destino)
    shutil.rmtree(anterior, ignore_errors=True)
