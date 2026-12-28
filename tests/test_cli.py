"""Comportamento da linha de comando diante de entradas ruins."""

import pytest

from lakehouse_cnpj.cli import main


@pytest.mark.parametrize("valor", ["0", "-5", "abc"])
def test_quantidade_de_empresas_invalida(tmp_path, valor):
    with pytest.raises(SystemExit) as saida:
        main(["gerar", "--competencia", "2026-01", "--dados", str(tmp_path), "--empresas", valor])
    assert saida.value.code == 2
    assert not list(tmp_path.iterdir())
