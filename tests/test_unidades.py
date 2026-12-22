from datetime import date
from decimal import Decimal

import pyarrow as pa
import pytest

from lakehouse_cnpj import cnpj, prata
from lakehouse_cnpj.armazenamento import Lago, publicar
from lakehouse_cnpj.layout import SITUACAO


def test_cnpj_numerico_e_alfanumerico():
    casos = {
        "00000000000191": True,  # Banco do Brasil
        "12ABC34501DE35": True,  # exemplo alfanumérico
        "00000000000192": False,
        "12ABC34501DE36": False,
        "12abc34501de35": False,
        "12:BC34501DE35": False,
        "191": False,
        None: False,
    }
    assert cnpj.validos(pa.array(list(casos))).to_pylist() == list(casos.values())


def test_calculo_escalar_concorda_com_vetorizado():
    bases = [f"{i * 7919:08d}{i % 9999 + 1:04d}" for i in range(500)] + ["A1B2C3D40001"]
    completos = pa.array([b + cnpj.calcular_dv(b) for b in bases])
    assert all(cnpj.validos(completos).to_pylist())


def test_datas_invalidas_viram_nulo():
    entrada = pa.array(["20240229", "20230229", "00000000", "0", None, "20240229"])
    dia = date(2024, 2, 29)
    assert prata.datas(entrada).to_pylist() == [dia, None, None, None, None, dia]


def test_capital():
    entrada = pa.array(["1000,00", "0,5", "7", "abc", None])
    esperado = [Decimal("1000.00"), Decimal("0.50"), Decimal("7.00"), None, None]
    assert prata._capital(entrada).to_pylist() == esperado


def test_situacao_com_e_sem_zero_a_esquerda():
    entrada = pa.array(["02", "2", "08", "99", None])
    assert prata._traduzir(entrada, SITUACAO).to_pylist() == [
        "ATIVA", "ATIVA", "BAIXADA", None, None,
    ]


@pytest.mark.parametrize("valor", ["2026-13", "2026", "../2026-01", ""])
def test_competencia_invalida(tmp_path, valor):
    with pytest.raises(ValueError):
        Lago(tmp_path, valor)


def test_falha_na_escrita_preserva_versao_anterior(tmp_path):
    destino = tmp_path / "competencia=2026-01"
    with publicar(destino) as pasta:
        (pasta / "a.txt").write_text("antiga")
    with pytest.raises(RuntimeError), publicar(destino) as pasta:
        (pasta / "a.txt").write_text("nova")
        raise RuntimeError
    assert (destino / "a.txt").read_text() == "antiga"
    assert [p.name for p in tmp_path.iterdir()] == [destino.name]


def test_recupera_versao_se_o_processo_caiu_durante_a_troca(tmp_path):
    destino = tmp_path / "competencia=2026-01"
    anterior = tmp_path / f"_old-{destino.name}"
    anterior.mkdir()
    (anterior / "a.txt").write_text("boa")
    with pytest.raises(RuntimeError), publicar(destino):
        raise RuntimeError
    assert (destino / "a.txt").read_text() == "boa"
