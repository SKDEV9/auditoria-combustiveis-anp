import pandas as pd
from pathlib import Path
import numpy as np

RAIZ_PROJETO = Path(__file__).resolve().parents[1]
PASTA_RAW = RAIZ_PROJETO / "data" / "raw"

PASTA_PROCESSED = RAIZ_PROJETO / "data" / "processed"
ARQUIVO_SAIDA = PASTA_PROCESSED / "combustiveis_tratado.parquet"

BANDEIRAS_PRINCIPAIS = ["BRANCA", "IPIRANGA", "VIBRA", "RAIZEN"]
MUNICIPIOS_SERRANA_DEMAIS = ["TERESOPOLIS", "NOVA FRIBURGO"]

COLUNAS_CATEGORICAS = [
    "regiao",
    "uf",
    "municipio",
    "produto",
    "bandeira",
    "grupo_bandeira",
    "regiao_estrategica",
    "ano_mes",
    "arquivo_origem",
]

COLUNAS_ORIGEM = [
    "Regiao - Sigla",
    "Estado - Sigla",
    "Municipio",
    "Revenda",
    "CNPJ da Revenda",
    "Produto",
    "Data da Coleta",
    "Valor de Venda",
    "Bandeira",
]

MAPA_COLUNAS = {
    "Regiao - Sigla": "regiao",
    "Estado - Sigla": "uf",
    "Municipio": "municipio",
    "Revenda": "revenda",
    "CNPJ da Revenda": "cnpj_revenda",
    "Produto": "produto",
    "Data da Coleta": "data_coleta",
    "Valor de Venda": "valor_venda",
    "Bandeira": "bandeira"
}

PRODUTOS_ESCOPO = ["GASOLINA", "ETANOL", "DIESEL S10"]

MAPA_BANDEIRAS = {
    "VIBRA ENERGIA": "VIBRA",
    "ALESAT": "ALE",
    "RAIZEN MIME": "RAIZEN",
    "ATEM' S": "ATEM'S",
    "D`MAIS": "D'MAIS"
}

def carregar_dados_raw(pasta_raw: Path) -> pd.DataFrame:
    dfs = []

    if not pasta_raw.exists():
        raise FileNotFoundError(f"Pasta não encontrada: {pasta_raw.resolve()}")

    arquivos = sorted(pasta_raw.glob("*.csv"))
    if not arquivos:
        raise FileNotFoundError(f"Nenhum CSV encontrado em: {pasta_raw.resolve()}")

    for arq in arquivos:
        df_temp = pd.read_csv(
            arq, sep=";", encoding="utf-8-sig", decimal=",", low_memory=False,
            usecols=COLUNAS_ORIGEM, dtype={"CNPJ da Revenda": "string"}
        )
        df_temp["arquivo_origem"] = arq.name
        dfs.append(df_temp)

    return pd.concat(dfs, ignore_index=True)


def limpar_e_padronizar(df: pd.DataFrame) -> pd.DataFrame:
    df = df.rename(columns=MAPA_COLUNAS)
    df = df.dropna(subset=list(MAPA_COLUNAS.values()))
    df = df[df["produto"].isin(PRODUTOS_ESCOPO)].copy()

    df["cnpj_revenda"] = df["cnpj_revenda"].str.replace(r"\D", "", regex=True).str.zfill(14)
    df["data_coleta"] = pd.to_datetime(df["data_coleta"], format="%d/%m/%Y", errors="raise")

    colunas_texto = ["municipio", "bandeira", "produto", "revenda"]
    for col in colunas_texto:
        df[col] = df[col].str.strip()

    df["bandeira"] = df["bandeira"].replace(MAPA_BANDEIRAS)
    df = df.sort_values("data_coleta").reset_index(drop=True)

    return df


def criar_colunas_derivadas(df: pd.DataFrame) -> pd.DataFrame:
    df["ano"] = df["data_coleta"].dt.year
    df["mes"] = df["data_coleta"].dt.month
    df["ano_mes"] = df["data_coleta"].dt.strftime("%Y-%m")

    df["grupo_bandeira"] = df["bandeira"].where(df["bandeira"].isin(BANDEIRAS_PRINCIPAIS), "OUTRAS")

    condicoes = [
        (df["uf"] == "RJ") & (df["municipio"] == "PETROPOLIS"),
        (df["uf"] == "RJ") & (df["municipio"].isin(MUNICIPIOS_SERRANA_DEMAIS)),
        (df["uf"] == "RJ") & (df["municipio"] == "RIO DE JANEIRO"),
        df["uf"] == "RJ",
        df["regiao"] == "SE"
    ]

    escolhas = [
        "Petrópolis",
        "Demais Região Serrana RJ",
        "Rio de Janeiro (Capital)",
        "Outros Municípios RJ",
        "Demais Sudeste (SP/MG/ES)"
    ]

    df["regiao_estrategica"] = np.select(
        condicoes, escolhas, default="Restante do Brasil"
    )

    for coluna in COLUNAS_CATEGORICAS:
        df[coluna] = df[coluna].astype("category")

    return df


def validar_qualidade(df: pd.DataFrame) -> None:
    assert df.isna().sum().sum() == 0, "Existem valores nulos na base tratada."
    assert set(df["produto"].unique()) == set(PRODUTOS_ESCOPO), (
        f"Produto inesperados encontrados: {df['produto'].unique()}"
    )
    assert (df["cnpj_revenda"].str.len() == 14).all(), "Existem CNPJs com tamanho diferente de 14."
    assert df["cnpj_revenda"].str.isdigit().all(), "Existem CNPJs com caracteres não numéricos."
    assert (df["valor_venda"] > 0).all(), "Existem preços menores ou iguais a zero."
    assert df.duplicated(subset=["cnpj_revenda", "produto", "data_coleta"]).sum() == 0, "Existem registos duplicados na chave."
    assert not df["bandeira"].isin(MAPA_BANDEIRAS.keys()).any(), "Existem bandeiras antigas não padronizadas."

    print("Todas as validações de qualidade passaram com sucesso!")

def main() -> None:
    df_raw = carregar_dados_raw(PASTA_RAW)
    mem_raw_mb = df_raw.memory_usage(deep=True).sum() / (1024**2)

    df_limpo = limpar_e_padronizar(df_raw)
    df_final = criar_colunas_derivadas(df_limpo)
    validar_qualidade(df_final)

    PASTA_PROCESSED.mkdir(parents=True, exist_ok=True)
    df_final.to_parquet(ARQUIVO_SAIDA, index=False)

    mem_final_mb = df_final.memory_usage(deep=True).sum() / (1024**2)
    tamanho_parquet_mb = ARQUIVO_SAIDA.stat().st_size / (1024**2)

    print(f"\nLinhas: {len(df_raw):,} (raw) -> {len(df_final):,} (final)")
    print(f"RAM: {mem_raw_mb:.1f} MB -> {mem_final_mb:.1f} MB")
    print(f"Parquet gerado: {ARQUIVO_SAIDA.name} ({tamanho_parquet_mb:.1f} MB)")
    print("\nDistribuição por regiao_estrategica:")
    print(df_final["regiao_estrategica"].value_counts())
    print("\nDistribuição por grupo_bandeira:")
    print(df_final["grupo_bandeira"].value_counts())

if __name__ == "__main__":
    main()