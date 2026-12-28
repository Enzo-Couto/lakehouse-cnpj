"""Verificações que bloqueiam a publicação da ouro quando falham."""

import json
import logging

import pyarrow.compute as pc

from lakehouse_cnpj import prata
from lakehouse_cnpj.armazenamento import Lago
from lakehouse_cnpj.bronze import ler_manifesto

log = logging.getLogger(__name__)
LIMITE_PADRAO = 0.01


class QualidadeInsuficiente(RuntimeError):
    pass


def _fracao(parte: int, total: int) -> float:
    return parte / total if total else 0.0


def executar(lago: Lago, limite: float = LIMITE_PADRAO) -> dict[str, dict]:
    estabelecimentos = duplicados = orfaos = sem_situacao = 0
    empresas = empresas_duplicadas = simples_duplicados = 0
    for bucket in prata.buckets(lago):
        est = prata.ler_bucket(
            lago, "estabelecimentos", bucket, ["cnpj", "cnpj_basico", "situacao"]
        )
        emp = prata.ler_bucket(lago, "empresas", bucket, ["cnpj_basico"])["cnpj_basico"]
        sim = prata.ler_bucket(lago, "simples", bucket, ["cnpj_basico"])["cnpj_basico"]
        estabelecimentos += len(est)
        duplicados += len(est) - pc.count_distinct(est["cnpj"]).as_py()
        sem_situacao += est["situacao"].null_count
        encontrados = pc.sum(pc.is_in(est["cnpj_basico"], value_set=emp)).as_py() or 0
        orfaos += len(est) - encontrados
        empresas += len(emp)
        empresas_duplicadas += len(emp) - pc.count_distinct(emp).as_py()
        simples_duplicados += len(sim) - pc.count_distinct(sim).as_py()

    rejeitados = prata.contar(lago, "prata", prata.REJEITADOS)
    manifestos = [ler_manifesto(lago, t) for t in prata.TRANSFORMACOES]
    lidas = sum(m["linhas"] for m in manifestos)
    malformadas = sum(m["malformadas"] for m in manifestos)
    esperado = ler_manifesto(lago, "estabelecimentos")["linhas"]

    # A prata descarta linhas com CNPJ básico inválido nas tabelas sem quarentena.
    descartadas = max(
        _fracao(m["linhas"] - prata.contar(lago, "prata", t), m["linhas"])
        for t, m in zip(prata.TRANSFORMACOES, manifestos, strict=True)
        if t != "estabelecimentos"
    )

    # nome: (valor medido, máximo aceito)
    medidas = {
        "sem_estabelecimentos": (int(estabelecimentos == 0), 0),
        "linhas_perdidas": (abs(esperado - estabelecimentos - rejeitados), 0),
        "cnpj_duplicado": (duplicados, 0),
        "empresa_duplicada": (empresas_duplicadas, 0),
        "simples_duplicado": (simples_duplicados, 0),
        "fracao_malformada": (_fracao(malformadas, lidas + malformadas), limite),
        "fracao_cnpj_invalido": (_fracao(rejeitados, esperado), limite),
        "fracao_cnpj_basico_invalido": (descartadas, limite),
        "fracao_sem_empresa": (_fracao(orfaos, estabelecimentos), limite),
        "fracao_situacao_desconhecida": (_fracao(sem_situacao, estabelecimentos), limite),
    }
    relatorio = {
        nome: {"valor": valor, "maximo": maximo, "ok": valor <= maximo}
        for nome, (valor, maximo) in medidas.items()
    }
    destino = lago.raiz / "qualidade" / f"{lago.competencia}.json"
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_text(json.dumps(relatorio, indent=2), "utf-8")

    falhas = [nome for nome, item in relatorio.items() if not item["ok"]]
    if falhas:
        raise QualidadeInsuficiente(f"verificações reprovadas: {', '.join(falhas)} ({destino})")
    log.info("qualidade: %d verificações aprovadas", len(relatorio))
    return relatorio
