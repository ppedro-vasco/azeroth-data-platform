# Azeroth Data Platform

[![testes](https://github.com/ppedro-vasco/azeroth-data-platform/actions/workflows/tests.yml/badge.svg)](https://github.com/ppedro-vasco/azeroth-data-platform/actions/workflows/tests.yml)

Pipeline de dados sobre a economia do World of Warcraft: coleta os leilões do jogo pela API da Blizzard, guarda o dado bruto, trata e deixa pronto para consulta por uma API e um dashboard.

## O problema

A casa de leilões do WoW muda o tempo todo e a API da Blizzard só entrega a foto do momento. Para responder "este item está barato ou caro?" é preciso coletar essas fotos, guardar o histórico e calcular métricas em cima dele.

## O que ele responde

| Pergunta | Tabela gold | Rota da API |
| --- | --- | --- |
| Quanto custa e quanto há à venda hoje? | `gold_daily_market_summary` | `/analytics/daily-summary` |
| Como o preço evoluiu? | `gold_price_history` | `/analytics/price-history` |
| Está barato ou caro? (z-score contra os 7 dias anteriores) | `gold_market_opportunities` | `/analytics/opportunities` |
| O item vende? | `gold_item_demand` | `/analytics/demand` |
| A oferta está concentrada no menor preço? | `gold_market_concentration` | `/analytics/concentration` |
| O mercado como um todo subiu ou caiu? | `gold_market_index` | `/analytics/market-index` |

## Arquitetura

```mermaid
flowchart LR
    B[API da Blizzard] -->|leilões| R[raw_auctions_data]
    R -->|JSON bruto| M[(MinIO<br/>bucket bronze)]
    M --> S[silver_auctions]
    S --> P[(PostgreSQL)]
    B -->|detalhes do item| D[dim_items]
    P -->|itens ainda sem cadastro| D
    D --> P
    P --> G[6 assets gold]
    G --> P
    P --> A[API FastAPI]
    A --> W[Dashboard Streamlit]
```

Orquestração com Dagster (webserver e daemon) e todos os serviços em Docker Compose.

## Fontes

| Fonte | Uso |
| --- | --- |
| `oauth.battle.net/token` | Autenticação (client credentials) |
| `/data/wow/connected-realm/3209/auctions` (região US) | Leilões do reino conectado 3209 (Azralon) |
| `/data/wow/item/{id}` | Nome, qualidade, classe e subclasse de cada item (`pt_BR`) |

## Camadas e assets

| Asset do Dagster | Camada | O que faz | Destino |
| --- | --- | --- | --- |
| `raw_auctions_data` | Bronze | Baixa o dump de leilões sem transformar | MinIO: `bronze/AAAA-MM-DD/raw_auctions_<data e hora UTC>.json` |
| `silver_auctions` | Silver | Extrai `item_id` e modificadores, calcula o preço unitário quando só há `buyout` e guarda uma linha por leilão **e por coleta** | Tabela `silver_auctions` |
| `dim_items` | Silver | Busca na API até 100 itens ainda sem cadastro por execução e faz upsert | Tabela `dim_items` |
| `gold_*` (6) | Gold | Recriam as tabelas de análise em SQL, cada uma em uma transação ([`queries.py`](data_pipeline/assets/gold/queries.py)) | Tabelas `gold_*` |

Os preços ficam em cobre, como vêm da API (10.000 cobres = 1 ouro).

### Decisões de cálculo

- **Oportunidade:** a mediana do dia é comparada com a dos 7 dias anteriores, sem incluir o próprio dia. `BUY` quando z ≤ -1,5, `SELL` quando z ≥ 1,5. Exige pelo menos 3 dias de histórico.
- **Demanda:** a API não informa vendas. Um leilão que some entre duas coletas, sem que desse tempo de expirar, conta como vendido (pode também ter sido cancelado). Coletas separadas por mais de 12 horas não são comparadas.
- **Índice:** soma das medianas de até 100 itens presentes em todos os dias, os de maior oferta.

## Como rodar

Pré-requisitos: Docker com Compose e um client da API da Blizzard.

```bash
git clone https://github.com/ppedro-vasco/azeroth-data-platform.git
cd azeroth-data-platform
cp .env.example .env   # preencha as variáveis
docker compose up -d --build
```

**Atenção à imagem do MinIO:** o `docker-compose.yaml` usa `minio/minio`, que não pôde ser baixada nos testes mais recentes (`pull access denied`). Se isso acontecer, crie um `docker-compose.override.yaml` (o Compose o lê automaticamente) com uma imagem alternativa:

```yaml
services:
  minio:
    image: cgr.dev/chainguard/minio:latest
```

Depois, abra o Dagster em <http://localhost:3000> e materialize todos os assets. Cada materialização é uma coleta: a demanda precisa de duas coletas próximas (por exemplo, de hora em hora) e as oportunidades, de coletas em pelo menos 4 dias.

Se você rodou uma versão anterior, a tabela `silver_auctions` mudou de chave: apague-a (ou o volume do Postgres) antes de materializar.

| Serviço | Endereço |
| --- | --- |
| Dagster | <http://localhost:3000> |
| API (Swagger) | <http://localhost:8000/docs> |
| Dashboard | <http://localhost:8501> |
| Console do MinIO | <http://localhost:9001> |
| PostgreSQL | `localhost:5333` |

## Testes

Os testes do SQL da camada gold rodam em um PostgreSQL de verdade, em um schema temporário desfeito no fim:

```bash
docker compose exec -w /opt/dagster/app dagster_webserver sh -c '
  pip install -q pytest &&
  TEST_DATABASE_URL=postgresql://$DAGSTER_POSTGRES_USER:$DAGSTER_POSTGRES_PASSWORD@postgres:5432/$DAGSTER_POSTGRES_DB \
  python -m pytest tests'
```

### O que foi verificado

Com o Compose acima (usando a imagem alternativa do MinIO) e **respostas simuladas no lugar da API da Blizzard**, o pipeline inteiro rodou em dez coletas ao longo de cinco dias, as rotas da API responderam 200 e o dashboard exibiu as oportunidades. Com credenciais reais e volume real de leilões, esta versão ainda não foi executada.

## Estrutura

```text
data_pipeline/   assets do Dagster (bronze, silver, gold), clientes de MinIO, Postgres e Blizzard
tests/           testes do SQL da camada gold
backend_api/     API FastAPI
dashboard/       app Streamlit
docker-compose.yaml
```

## Limitações

- Testes cobrem só o SQL da camada gold.
- Um único reino, fixo no código. O endpoint de commodities (itens vendidos na região inteira) não é coletado.
- Variações do mesmo item (modificadores) entram no mesmo preço.
- As tabelas gold são recalculadas por inteiro a cada execução, e a silver cresce a cada coleta.
- Itens que a API não encontra são consultados de novo a cada execução.
- As funções de limpeza por retenção existem, mas nenhum asset as chama.

## Próximos passos

1. Agendar a coleta de hora em hora e a limpeza por retenção.
2. Transformar a gold em tabelas incrementais.
3. Adicionar testes das transformações da silver e checagens de qualidade nos assets.
4. Mostrar no dashboard o histórico de preço e o índice de mercado.
