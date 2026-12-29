---

## Decisão #02 — Diagnóstico de Qualidade e Regras do Pipeline de Limpeza (Fase 1 → Fase 2)

- **Data:** 29/12/2026
- **Fase:** Fase 1 — Diagnóstico Raw / Fase 2 — Data Wrangling
- **Status:** Aprovada

### Contexto (Evidências da Auditoria em 2.616.253 registos brutos)
1. **Coluna descontinuada:** `Valor de Compra` apresentou 100% de valores nulos (2.616.253).
2. **Linhas em branco:** 9.114 registos do ficheiro `AUTOMOTIVOS_2025.01.csv` estavam 100% vazios em todas as colunas de origem (restam 2.607.139 registos válidos).
3. **Inconsistência de nomenclatura e ordenação:** o ficheiro do 1º semestre de 2024 utiliza `_` (`2024_01`) enquanto os demais utilizam `.` (`2024.02`), invertendo a ordem alfabética simples.
4. **Corrupção silenciosa de tipo em CNPJ:** 100% dos 384.208 registos de `2025.02` vieram sem máscara, sendo lidos como `int` e perdendo zeros à esquerda em 231.399 linhas (60,2% do semestre).
5. **Unidade de medida:** `R$ / m³` e `R$ / m3` ocorrem exclusivamente em `GNV`; todos os combustíveis líquidos estão em `R$ / litro`.
6. **Fragmentação de bandeiras:** 58 valores distintos, incluindo nomes duplicados da mesma distribuidora (`VIBRA` vs. `VIBRA ENERGIA`; `ALESAT` vs. `ALE`; `RAIZEN` vs. `RAIZEN MIME`) e ruídos de pontuação (`ATEM' S`, ``D`MAIS``).
7. **Outliers legítimos:** extremos superiores (`R$ 9,29` em Gasolina e Diesel S10 em SP; `R$ 7,44` em Etanol no AC) repetem-se em múltiplas coletas dos mesmos postos reais, caracterizando preços reais de mercado e não erros grosseiros de digitação.

### Decisão (Regras do Pipeline `src/etl_limpeza.py`)
1. **Leitura segura:** forçar `dtype={"CNPJ da Revenda": "string"}` na leitura para impedir a perda de zeros à esquerda e usar `usecols` para não carregar colunas descartadas na memória.
2. **Seleção de colunas e renomeação (`snake_case`):** descartar `Valor de Compra` (100% nula) e colunas de endereço granular desnecessárias para as perguntas de negócio (`Nome da Rua`, `Numero Rua`, `Complemento`, `Bairro`, `Cep`), mantendo `regiao`, `uf`, `municipio`, `revenda`, `cnpj_revenda`, `produto`, `data_coleta`, `valor_venda`, `bandeira` e `arquivo_origem`.
3. **Limpeza de nulos e filtro de escopo:** remover as 9.114 linhas totalmente vazias e filtrar exclusivamente os 3 produtos da frota (`GASOLINA`, `ETANOL`, `DIESEL S10` — 1.729.700 registos), todos em `R$ / litro`.
4. **Padronização de chave e datas:**
   - `cnpj_revenda`: remover caracteres não numéricos (`\D`) e aplicar `zfill(14)` para unificar os 6 semestres em 14 dígitos puros.
   - `data_coleta`: converter com `format="%d/%m/%Y"` e ordenar cronologicamente por esta coluna (nunca pelo nome do ficheiro).
   - Validar 0 duplicados na chave `(cnpj_revenda, produto, data_coleta)` *após* a padronização.
5. **Padronização de bandeiras:**
   - `bandeira_padronizada`: `VIBRA ENERGIA` → `VIBRA`, `ALESAT` → `ALE`, `RAIZEN MIME` → `RAIZEN`, `ATEM' S` → `ATEM'S`, ``D`MAIS`` → `D'MAIS`.
   - `grupo_bandeira`: categorizar em `BRANCA`, `VIBRA`, `IPIRANGA`, `RAIZEN` e `OUTRAS` para viabilizar a comparação da Pergunta 3.
6. **Colunas derivadas (Feature Engineering):**
   - Temporais: `ano`, `mes`, `ano_mes` (`YYYY-MM`).
   - Geográfica estratégica (`regiao_estrategica`): `Petrópolis`, `Demais Região Serrana RJ` (`TERESOPOLIS`, `NOVA FRIBURGO`), `Rio de Janeiro (Capital)`, `Outros Municípios RJ`, `Demais Sudeste (SP/MG/ES)` e `Restante do Brasil`.
7. **Política de outliers:** manter todos os preços extremos válidos na camada `processed`; a identificação e análise de impacto serão conduzidas via IQR e percentis na Fase 3 (EDA).
8. **Formato de saída:** otimizar tipos (`category` para dimensões repetitivas) e exportar em formato **Parquet** (`data/processed/combustiveis_tratado.parquet`).

### Impactos
- Redução drástica do consumo de RAM e do tempo de leitura nos notebooks de EDA.
- Reprodutibilidade total: novos semestres podem ser colocados em `data/raw/` e reprocessados com um único comando.