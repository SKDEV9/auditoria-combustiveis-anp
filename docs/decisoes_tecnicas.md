# Registro de Decisões Técnicas — Auditoria de Combustíveis ANP

Este documento registra as decisões de engenharia, escopo e metodologia adotadas ao longo do projeto, garantindo rastreabilidade e reprodutibilidade das análises.

---

## Decisão #01 — Fonte de Dados, Escopo de Produtos e Recorte Temporal

- **Data:** 29/12/2026
- **Fase:** Fase 0 — Setup e Obtenção dos Dados
- **Status:** Aprovada

### Contexto
A série histórica oficial da ANP (Agência Nacional do Petróleo, Gás Natural e Biocombustíveis) disponibiliza dados desde 2004 em arquivos separados por tipo de produto (Combustíveis Automotivos e GLP) e por granularidade temporal (arquivos semestrais, mensais e das últimas 4 semanas). No momento da coleta, estão disponíveis os semestres completos até 2025 e apenas o 1º semestre de 2026.

### Decisão
1. **Fonte e Escopo de Produto:** Utilizar exclusivamente os arquivos de **Combustíveis Automotivos** da Série Histórica de Preços da ANP, descartando arquivos de GLP (gás de cozinha).
2. **Granularidade dos Arquivos:** Utilizar apenas os arquivos **semestrais consolidados**, sem misturar arquivos mensais ou das últimas 4 semanas.
3. **Recorte Temporal:** Fechar a amostra no **triênio completo de 2023 a 2025** (6 arquivos semestrais / 36 meses consecutivos), **excluindo deliberadamente o 1º semestre de 2026**.

Arquivos selecionados (salvos em `data/raw/`, somando **423,2 MB** em disco e **2.616.253** linhas brutas):
- `Preços semestrais - AUTOMOTIVOS_2023.01.csv` (70,8 MB | 431.576 linhas)
- `Preços semestrais - AUTOMOTIVOS_2023.02.csv` (76,9 MB | 472.424 linhas)
- `Preços semestrais - AUTOMOTIVOS_2024_01.csv` (77,6 MB | 477.140 linhas)
- `Preços semestrais - AUTOMOTIVOS_2024.02.csv` (68,5 MB | 421.382 linhas)
- `Preços semestrais - AUTOMOTIVOS_2025.01.csv` (68,6 MB | 429.523 linhas)
- `Preços semestrais - AUTOMOTIVOS_2025.02.csv` (60,8 MB | 384.208 linhas)

### Justificativa
- **Alinhamento ao problema de negócio:** A auditoria atende uma operação de frota logística (Gasolina Comum, Etanol e Diesel S10); dados de GLP não pertencem ao domínio do problema.
- **Prevenção de duplicidade:** Misturar arquivos mensais ou das últimas 4 semanas com consolidados semestrais introduziria registros duplicados na ingestão.
- **Sazonalidade balanceada (motivo da exclusão de 2026-01):** Três anos fechados garantem peso idêntico para todos os 12 meses do ano (3 ocorrências de cada mês), permitindo observar ciclos sazonais reais (ex.: safra e entressafra da cana no Etanol). Incluir apenas o 1º semestre de 2026 sobrepesaria os meses de janeiro a junho (4 ocorrências contra 3 de jul–dez), distorcendo médias globais, dispersão e comparativos anuais (*Year-over-Year*).
- **Viabilidade computacional:** O recorte de 3 anos equilibra relevância histórica atual e volume realista (~2,6 milhões de registros brutos) para processamento local eficiente em Pandas.

### Impactos e Restrições
- Os resultados e recomendações refletem o comportamento de preços e dispersão regional do triênio **2023–2025**.
- O pipeline na Fase 2 foi construído de forma modular para que novos semestres fechados (como 2026 completo, quando publicado) possam ser incorporados em `data/raw/` e reprocessados sem reescrever a lógica analítica.

---

## Decisão #02 — Diagnóstico de Qualidade e Regras do Pipeline de Limpeza (Fase 1 → Fase 2)

- **Data:** 29/12/2026
- **Fase:** Fase 1 — Diagnóstico Raw / Fase 2 — Data Wrangling
- **Status:** Aprovada

### Contexto (Evidências da Auditoria em 2.616.253 registros brutos)
1. **Coluna descontinuada:** `Valor de Compra` apresentou 100% de valores nulos (2.616.253).
2. **Linhas em branco:** 9.114 registros do arquivo `AUTOMOTIVOS_2025.01.csv` estavam 100% vazios em todas as colunas de origem (restam 2.607.139 registros válidos).
3. **Inconsistência de nomenclatura e ordenação:** o arquivo do 1º semestre de 2024 utiliza `_` (`2024_01`) enquanto os demais utilizam `.` (`2024.02`), invertendo a ordem alfabética simples.
4. **Corrupção silenciosa de tipo em CNPJ:** 100% dos 384.208 registros de `2025.02` vieram sem máscara, sendo lidos como `int` e perdendo zeros à esquerda em 231.399 linhas (60,2% do semestre: 209.954 com 13 dígitos, 19.591 com 12, 1.368 com 11 e 486 com 10).
5. **Unidade de medida:** `R$ / m³` (46.940) e `R$ / m3` (8.732) somam exatamente os 55.672 registros de `GNV`; todos os combustíveis líquidos estão em `R$ / litro`.
6. **Fragmentação de bandeiras:** 58 valores distintos na base válida, incluindo nomes duplicados da mesma distribuidora (`VIBRA` vs. `VIBRA ENERGIA`; `ALESAT` vs. `ALE`; `RAIZEN` vs. `RAIZEN MIME`) e ruídos de pontuação (`ATEM' S`, `D` + crase + `MAIS`).
7. **Outliers legítimos:** extremos superiores (`R$ 9,29` em Gasolina e Diesel S10 em SP; `R$ 7,44` em Etanol no AC) repetem-se em múltiplas coletas dos mesmos postos reais, caracterizando preços reais de mercado e não erros grosseiros de digitação.

### Decisão (Regras do Pipeline `src/etl_limpeza.py`)
1. **Leitura segura:** ancorar caminhos em `Path(__file__).resolve().parents[1]`, usar `low_memory=False`, forçar `dtype={"CNPJ da Revenda": "string"}` na leitura para impedir a perda de zeros à esquerda e usar `usecols` para não carregar colunas descartadas na memória.
2. **Seleção de colunas e renomeação (`snake_case`):** descartar `Valor de Compra` (100% nula) e colunas de endereço granular (`Nome da Rua`, `Numero Rua`, `Complemento`, `Bairro`, `Cep`), mantendo `regiao`, `uf`, `municipio`, `revenda`, `cnpj_revenda`, `produto`, `data_coleta`, `valor_venda`, `bandeira` e `arquivo_origem`.
3. **Limpeza de nulos e filtro de escopo:** remover linhas com valores nulos nas colunas selecionadas (as 9.114 linhas vazias) e filtrar exclusivamente os 3 produtos da frota (`GASOLINA`: 677.522; `ETANOL`: 572.908; `DIESEL S10`: 479.270 — totalizando **1.729.700** registros), todos em `R$ / litro`.
4. **Padronização de chave, datas e textos:**
   - `cnpj_revenda`: remover caracteres não numéricos (`\D`) e aplicar `zfill(14)` para unificar os 6 semestres em 14 dígitos puros.
   - `data_coleta`: converter com `format="%d/%m/%Y"` e `errors="raise"` (comportamento *fail-fast*) e ordenar cronologicamente por esta coluna (nunca pelo nome do arquivo).
   - Aplicar `.str.strip()` em `municipio`, `bandeira`, `produto` e `revenda` antes do mapeamento de bandeiras.
5. **Padronização de bandeiras:**
   - `bandeira` (sobrescrita após limpeza de espaços): `VIBRA ENERGIA` → `VIBRA`, `ALESAT` → `ALE`, `RAIZEN MIME` → `RAIZEN`, `ATEM' S` → `ATEM'S`, `D`MAIS` → `D'MAIS`.
   - `grupo_bandeira`: categorizar em `BRANCA`, `IPIRANGA`, `VIBRA`, `RAIZEN` e `OUTRAS` para viabilizar a comparação da Pergunta 3.
6. **Colunas derivadas (*Feature Engineering*):**
   - Temporais: `ano`, `mes`, `ano_mes` (`YYYY-MM`).
   - Geográfica estratégica (`regiao_estrategica` via `np.select` vetorizado): `Petrópolis`, `Demais Região Serrana RJ` (`TERESOPOLIS`, `NOVA FRIBURGO`), `Rio de Janeiro (Capital)`, `Outros Municípios RJ`, `Demais Sudeste (SP/MG/ES)` e `Restante do Brasil`.
7. **Política de outliers:** manter todos os preços extremos válidos na camada `processed`; a identificação e análise de impacto serão conduzidas via IQR e percentis na Fase 3 (EDA).
8. **Quality Gate (`validar_qualidade`):** validar automaticamente com `assert` antes da gravação — zero nulos no DataFrame final, exatamente os 3 produtos do escopo, 100% dos CNPJs com 14 caracteres numéricos, todos os preços `> 0`, zero duplicados na chave `(cnpj_revenda, produto, data_coleta)` *após* a padronização e ausência de chaves antigas de `MAPA_BANDEIRAS`.

### Impactos
- Consistência garantida de ponta a ponta entre ingestão, notebooks de EDA e consumo no Excel/Power Query.
- Reprodutibilidade total com execução única (`python src/etl_limpeza.py`).

---

## Decisão #03 — Otimização de Memória, Contrato Parquet e Métricas Validadas (Fase 2)

- **Data:** 30/12/2026
- **Fase:** Fase 2 — Data Wrangling (Encerramento)
- **Status:** Aprovada

### Contexto
Após a implementação completa do pipeline `src/etl_limpeza.py` (Python 3.14.11, Pandas 3.1.2), era necessário confirmar a eficiência de armazenamento, o ganho de memória ao converter dimensões repetitivas para `category` e a integridade das distribuições finais antes de iniciar a EDA.

### Decisão
1. Converter para `category` as colunas repetitivas: `regiao`, `uf`, `municipio`, `produto`, `bandeira`, `grupo_bandeira`, `regiao_estrategica`, `ano_mes` e `arquivo_origem`.
2. Manter `cnpj_revenda` como `string` (por ser identificador/chave), `revenda` como texto, `data_coleta` como `datetime64[us]`, `valor_venda` como `float64` e `ano`/`mes` como inteiros.
3. Exportar a camada tratada exclusivamente em **Parquet** (`data/processed/combustiveis_tratado.parquet`), mantendo-o fora do controle de versão via `.gitignore`.

### Resultados Validados na Execução Final
- **Validações automáticas:** todas as asserções de `validar_qualidade` passaram sem erros.
- **Volume:** `2.616.253` linhas (*raw*) → **`1.729.700`** linhas (*final*), cobrindo `2023-01-02` a `2025-12-31`.
- **Memória RAM:** `532,1 MB` (*raw* na execução final) → **`157,4 MB`** (*final*), redução de **70,4%**. *(Observação: em execuções anteriores do mesmo script antes da instalação do `pyarrow`, `df_raw` ocupava `1.490,2 MB` com as mesmas 10 colunas; a queda provável decorre da mudança de representação interna de strings para backend Arrow, hipótese ainda não isolada em teste dedicado.)*
- **Tamanho em disco:** `423,2 MB` (6 CSVs brutos) → **`13,3 MB`** (`combustiveis_tratado.parquet`), redução de **96,9%** (~31,8× menor).

#### Distribuição por `regiao_estrategica` (Total: 1.729.700)
| Região Estratégica | Registros | % do Total |
| :--- | ---: | ---: |
| Restante do Brasil | 880.734 | 50,9% |
| Demais Sudeste (SP/MG/ES) | 720.503 | 41,7% |
| Outros Municípios RJ | 88.861 | 5,1% |
| Rio de Janeiro (Capital) | 29.118 | 1,7% |
| Demais Região Serrana RJ | 5.378 | 0,3% |
| Petrópolis | 5.106 | 0,3% |

*(Total no Estado do RJ: **128.463** registros; Petrópolis representa ~4,0% da amostra fluminense.)*

#### Distribuição por `grupo_bandeira` (Total: 1.729.700)
| Grupo de Bandeira | Registros | % do Total |
| :--- | ---: | ---: |
| BRANCA | 613.657 | 35,5% |
| IPIRANGA | 362.176 | 20,9% |
| VIBRA | 351.469 | 20,3% |
| RAIZEN | 252.289 | 14,6% |
| OUTRAS | 150.109 | 8,7% |

*(Entre as bandeiras individuais consolidadas fora das 4 principais, destacam-se `ALE` com 60.876 registros, `SABBÁ` com 16.936, `ATEM'S` com 7.556 e `RODOIL` com 6.783.)*

### Impactos
- Leitura quase instantânea e com tipagem preservada para o notebook `notebooks/02_eda_analise.ipynb` (Fase 3).
- Base pronta para geração de visões agregadas leves para consumo no Excel/Power Query (Fase 4).