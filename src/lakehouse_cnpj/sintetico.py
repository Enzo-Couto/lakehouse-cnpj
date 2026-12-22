"""Gera ZIPs fictícios no layout da Receita, para demonstração e testes."""

import csv
import io
import random
import zipfile
from datetime import date, timedelta

from lakehouse_cnpj.armazenamento import Lago
from lakehouse_cnpj.cnpj import calcular_dv

MUNICIPIOS = [
    ("7107", "SÃO PAULO", "SP"), ("6001", "RIO DE JANEIRO", "RJ"),
    ("4123", "BELO HORIZONTE", "MG"), ("7535", "CURITIBA", "PR"),
    ("8801", "PORTO ALEGRE", "RS"), ("3849", "SALVADOR", "BA"),
]
CNAES = [
    ("6201501", "Desenvolvimento de programas de computador sob encomenda"),
    ("4781400", "Comércio varejista de artigos do vestuário e acessórios"),
    ("5611201", "Restaurantes e similares"),
    ("9602501", "Cabeleireiros, manicure e pedicure"),
    ("4120400", "Construção de edifícios"),
]
_LETRAS = "ABCDEFGHJKLMNPQRSTUVWXYZ"


def _zip(lago: Lago, nome: str, linhas: list[list[str]]) -> None:
    texto = io.StringIO()
    csv.writer(texto, delimiter=";", quoting=csv.QUOTE_ALL, lineterminator="\n").writerows(linhas)
    lago.entrada.mkdir(parents=True, exist_ok=True)
    # ZipInfo sem data usa 1980 fixo: o mesmo conteúdo gera sempre o mesmo hash.
    membro = zipfile.ZipInfo(f"{nome}.csv")
    membro.compress_type = zipfile.ZIP_DEFLATED
    with zipfile.ZipFile(lago.entrada / f"{nome}.zip", "w") as pacote:
        pacote.writestr(membro, texto.getvalue().encode("latin1"))


def gerar(lago: Lago, empresas: int = 5_000, semente: int = 42) -> None:
    """Cria a competência. Cerca de 0,2% dos CNPJs sai com dígito errado, de propósito."""
    sorteio = random.Random(semente)
    fim = date.fromisoformat(f"{lago.competencia}-01")
    emp, est, sim, soc = [], [], [], []
    for i in range(empresas):
        basico = f"{90_000_000 + i}"
        if i % 20 == 0:  # parte das empresas já no formato alfanumérico
            basico = f"{sorteio.choice(_LETRAS)}{i:06d}{sorteio.choice(_LETRAS)}"
        mei = sorteio.random() < 0.5
        porte = "01" if mei else sorteio.choice(["01", "03", "05"])
        capital = f"{sorteio.randint(1, 500) * 1000},00"
        emp.append([basico, f"EMPRESA FICTÍCIA {i}", "2135" if mei else "2062", "49",
                    capital, porte, ""])
        filiais = 1 if mei else sorteio.choice([1, 1, 1, 2, 3])
        for ordem in range(1, filiais + 1):
            base = f"{basico}{ordem:04d}"
            dv = calcular_dv(base)
            if sorteio.random() < 0.002:
                dv = f"{(int(dv) + 1) % 100:02d}"
            inicio = fim - timedelta(days=sorteio.randint(1, 3650))
            baixada = sorteio.random() < 0.3
            situacao = inicio
            if baixada:
                situacao += timedelta(days=sorteio.randint(0, (fim - inicio).days))
            codigo, _, uf = sorteio.choice(MUNICIPIOS)
            est.append([
                basico, base[8:], dv, "1" if ordem == 1 else "2", "", "08" if baixada else "02",
                f"{situacao:%Y%m%d}", "01" if baixada else "00", "", "", f"{inicio:%Y%m%d}",
                sorteio.choice(CNAES)[0], "", "RUA", "FICTICIA", "S/N", "", "CENTRO", "00000000",
                uf, codigo, "", "", "", "", "", "", "", "", "",
            ])
        if mei or sorteio.random() < 0.5:
            sim.append([basico, "S", "20200101", "00000000", "S" if mei else "N",
                        "20200101" if mei else "00000000", "00000000"])
        if not mei:
            for j in range(sorteio.randint(1, 3)):
                soc.append([basico, "2", f"PESSOA FICTÍCIA {i}-{j}", "***000000**", "49",
                            "20200101", "", "***000000**", "", "00",
                            str(sorteio.randint(3, 9))])

    metade = len(est) // 2
    _zip(lago, "Empresas0", emp)
    _zip(lago, "Estabelecimentos0", est[:metade])
    _zip(lago, "Estabelecimentos1", est[metade:])
    _zip(lago, "Simples", sim)
    _zip(lago, "Socios0", soc)
    _zip(lago, "Cnaes", [list(c) for c in CNAES])
    _zip(lago, "Municipios", [[codigo, nome] for codigo, nome, _ in MUNICIPIOS])
