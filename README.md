# Lakehouse CNPJ

Pipeline que transforma os dados abertos de CNPJ da Receita Federal em tabelas analíticas, em
três camadas de arquivos Parquet. Roda com Python e PyArrow, sem servidor, Spark ou Docker.

**Perguntas que ele responde:** onde estão os estabelecimentos ativos de cada atividade? Quantos
abrem e fecham por mês? Que proporção dos abertos em cada ano segue ativa?

```mermaid
flowchart LR
    Z[ZIPs da Receita] --> B[Bronze<br/>texto, sem dados pessoais]
    B --> P[Prata<br/>tipada, em buckets]
    B --> R[CNPJs rejeitados]
    P --> Q{Qualidade}
    R --> Q
    Q -- aprovada --> O[Ouro<br/>agregados]
    Q -- reprovada --> X[Para com erro]
```

## Como rodar

Requer Python 3.12 ou mais novo. Os comandos geram uma base **fictícia** e executam tudo:

```
python -m venv .venv
.venv\Scripts\activate          # Linux e macOS: source .venv/bin/activate
pip install -e ".[dev]"
lakehouse-cnpj gerar --competencia 2026-01
lakehouse-cnpj executar --competencia 2026-01
lakehouse-cnpj mostrar --competencia 2026-01
pytest
```

Para usar dados reais, baixe os ZIPs de um mês na página de dados abertos da Receita, coloque-os em
`data/landing/AAAA-MM/` e rode `executar` com essa competência. São necessários os arquivos
Empresas, Estabelecimentos, Simples, Socios, Cnaes e Municipios. Não há download automático.

## Tabelas da camada ouro

| Tabela | Conteúdo |
|---|---|
| `estabelecimentos_ativos` | Quantidade por UF, município, CNAE, porte e MEI |
| `movimento_mensal` | Aberturas, baixas e saldo por mês e UF |
| `coorte_abertura` | Por ano de abertura, quantos seguem ativos |
| `perfil_socios` | Quantidade por tipo de sócio e faixa etária |

## Decisões técnicas

- **PyArrow em vez de Spark.** Os arquivos cabem em uma máquina se forem lidos em lotes. O custo
  é escrever à mão o que um motor faria sozinho, como dividir os joins.
- **Buckets pelo último caractere do CNPJ básico.** Todas as tabelas da prata seguem a mesma
  divisão, então cada join carrega só um bucket por vez.
- **CNPJ é texto.** Desde julho de 2026 há CNPJs com letras. A validação dos dígitos aceita os
  dois formatos e é vetorizada.
- **Reprocessar não duplica.** Cada competência é uma partição substituída por inteiro. A bronze
  compara o SHA-256 dos ZIPs e pula o que não mudou (`--forcar` ignora isso).
- **Falha não corrompe.** A escrita ocorre em pasta temporária, trocada apenas no final.
- **Qualidade bloqueia a ouro.** São nove verificações, entre elas duplicidade, linhas perdidas e
  estabelecimentos sem empresa. O relatório fica em `data/qualidade/`.
- **Privacidade.** Nome e documento de sócios, razão social, contatos e logradouro são descartados
  na leitura. Eles continuam nos ZIPs originais em `data/`, pasta ignorada pelo Git.

## Desempenho

Com 300 mil empresas fictícias (389 mil estabelecimentos), `executar` levou 9,6 s em um computador
com Windows, com pico de 101 MB na memória gerenciada pelo Arrow. É uma única medição.

## Limitações

- Ainda não foi executado com os arquivos reais, que são muito maiores.
- O [layout oficial](https://www.gov.br/receitafederal/dados/cnpj-metadados.pdf) define colunas,
  códigos e o separador. Ele não informa codificação, formato de data nem separador decimal:
  o código assume Latin-1, `AAAAMMDD` e vírgula.
- São arquivos Parquet simples, sem transações ou histórico de versões como em Delta e Iceberg.
  Durante a troca de uma partição, um leitor simultâneo pode não encontrá-la por um instante.
- `movimento_mensal` usa a situação atual: um estabelecimento reaberto não aparece como baixa.

## Licença

[MIT](LICENSE)
