"""Comportamento da linha de comando diante de entradas ruins."""

import pytest

from lakehouse_cnpj.cli import main


@pytest.mark.parametrize("valor", ["0", "-5", "abc"])
def test_quantidade_de_empresas_invalida(tmp_path, valor):
    with pytest.raises(SystemExit) as saida:
        main(["gerar", "--competencia", "2026-01", "--dados", str(tmp_path), "--empresas", valor])
    assert saida.value.code == 2
    assert not list(tmp_path.iterdir())


def _truncar(conteudo: bytes) -> bytes:
    return conteudo[: len(conteudo) // 2]


def _corromper_dados(conteudo: bytes) -> bytes:
    meio = len(conteudo) // 2
    invertidos = bytes(b ^ 0xFF for b in conteudo[meio : meio + 20])
    return conteudo[:meio] + invertidos + conteudo[meio + 20 :]


@pytest.mark.parametrize("estragar", [_truncar, _corromper_dados])
def test_zip_corrompido_informa_o_arquivo(tmp_path, caplog, estragar):
    comum = ["--competencia", "2026-01", "--dados", str(tmp_path)]
    assert main(["gerar", *comum, "--empresas", "200"]) == 0
    caminho = tmp_path / "landing" / "2026-01" / "Empresas0.zip"
    caminho.write_bytes(estragar(caminho.read_bytes()))
    assert main(["executar", *comum]) == 1
    assert "ZIP corrompido" in caplog.text
    assert "Empresas0.zip" in caplog.text
    assert not list((tmp_path / "bronze").glob("empresas/*"))
