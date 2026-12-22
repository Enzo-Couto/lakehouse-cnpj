"""Validação vetorizada de CNPJ, numérico ou alfanumérico."""

import pyarrow as pa
import pyarrow.compute as pc

# Cada caractere vale seu código ASCII menos 48: '0' = 0, 'A' = 17. O índice nesta lista é
# exatamente esse valor; os sinais entre '9' e 'A' são barrados antes pela regex.
_ALFABETO = pa.array([chr(c) for c in range(ord("0"), ord("Z") + 1)])
_FORMATO = r"^[0-9A-Z]{12}[0-9]{2}$"
_PESOS_1 = [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]
_PESOS_2 = [6, *_PESOS_1]


def _digito(valores: list, pesos: list[int]):
    soma = pc.multiply(valores[0], pesos[0])
    for valor, peso in zip(valores[1:], pesos[1:], strict=True):
        soma = pc.add(soma, pc.multiply(valor, peso))
    resto = pc.subtract(soma, pc.multiply(pc.divide(soma, 11), 11))
    return pc.if_else(pc.less(resto, 2), 0, pc.subtract(11, resto))


def validos(cnpjs: pa.Array) -> pa.Array:
    """Máscara booleana, sem nulos, dos CNPJs com formato e dígitos corretos."""
    formato = pc.fill_null(pc.match_substring_regex(cnpjs, _FORMATO), False)
    seguros = pc.if_else(formato, cnpjs, "0" * 14)
    valores = [
        pc.index_in(pc.utf8_slice_codeunits(seguros, i, i + 1), value_set=_ALFABETO)
        for i in range(14)
    ]
    dv1 = _digito(valores[:12], _PESOS_1)
    dv2 = _digito([*valores[:12], dv1], _PESOS_2)
    corretos = pc.and_(pc.equal(valores[12], dv1), pc.equal(valores[13], dv2))
    return pc.and_(formato, corretos)


def calcular_dv(base: str) -> str:
    """Dígitos verificadores de uma base de 12 caracteres."""
    valores = [ord(c) - 48 for c in base]
    for pesos in (_PESOS_1, _PESOS_2):
        resto = sum(v * p for v, p in zip(valores, pesos, strict=True)) % 11
        valores.append(0 if resto < 2 else 11 - resto)
    return f"{valores[12]}{valores[13]}"
