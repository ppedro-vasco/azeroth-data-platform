# Azeroth Data Platform

Pipeline de dados sobre a economia do World of Warcraft: coleta os leilões do jogo pela API da Blizzard, guarda o dado bruto, trata e deixa pronto para consulta por uma API e um dashboard.

## O problema

A casa de leilões do WoW muda o tempo todo e a API da Blizzard só entrega a foto do momento. Para responder "este item está barato ou caro?" é preciso coletar essas fotos, guardar o histórico e calcular métricas em cima dele.

## Estado atual

O projeto está no meio de uma reorganização para o modelo de assets do Dagster.

| Parte | Situação |
| --- | --- |
| Bronze (ingestão) | Funciona |
| Silver (leilões e dimensão de itens) | Funciona |
| Gold (métricas) | **Ainda não portada.** Os arquivos em `data_pipeline/assets/gold/` são só marcadores |
| API (FastAPI) | Sobe; as rotas `/analytics/*` respondem erro 500 enquanto as tabelas gold não existirem |
| Dashboard (Streamlit) | Sobe; depende de `/analytics/opportunities`, então ainda não mostra dados |
| Agendamento | Ainda não portado; a execução é manual |

A primeira versão tinha a camada gold em SQL (resumo diário, histórico de preços, oportunidades por z-score, demanda estimada, concentração de mercado e índice de preços). O código está no histórico: [`gold_layer.py`](https://github.com/ppedro-vasco/azeroth-data-platform/blob/62f0c06/data_pipeline/assets/gold_layer.py).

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
    P --> A[API FastAPI]
    A --> W[Dashboard Streamlit]
    P -.-> G[Gold<br/>a portar]
    G -.-> P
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
| `raw_auctions_data` | Bronze | Baixa o dump de leilões sem transformar | MinIO: `bronze/AAAA-MM-DD/raw_auctions_AAAA-MM-DD.json` |
| `silver_auctions` | Silver | Extrai `item_id` e modificadores, calcula o preço unitário quando só há `buyout` e carimba a data da coleta | Tabela `silver_auctions` |
| `dim_items` | Silver | Busca na API até 100 itens ainda sem cadastro por execução e faz upsert | Tabela `dim_items` |

Os preços ficam em cobre, como vêm da API (10.000 cobres = 1 ouro).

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

Depois, abra o Dagster em <http://localhost:3000> e materialize os três assets.

| Serviço | Endereço |
| --- | --- |
| Dagster | <http://localhost:3000> |
| API (Swagger) | <http://localhost:8000/docs> |
| Dashboard | <http://localhost:8501> |
| Console do MinIO | <http://localhost:9001> |
| PostgreSQL | `localhost:5333` |

### O que foi verificado

Com o Compose acima (usando a imagem alternativa do MinIO) e **respostas simuladas no lugar da API da Blizzard**, os três assets executaram com sucesso, gravaram em `silver_auctions` e `dim_items`, e a rota `/items/` respondeu 200. A coleta com credenciais reais não foi repetida nessa verificação.

## Estrutura

```text
data_pipeline/   assets do Dagster (bronze, silver, gold), clientes de MinIO, Postgres e Blizzard
backend_api/     API FastAPI
dashboard/       app Streamlit
docker-compose.yaml
```

## Limitações

- Sem testes automatizados.
- `silver_auctions` usa o id do leilão como chave: um leilão visto de novo em outra coleta é ignorado, o que impede acompanhar a evolução dele.
- Duas coletas no mesmo dia sobrescrevem o mesmo arquivo bronze.
- Um único reino, fixo no código. O endpoint de commodities (itens vendidos na região inteira) não é coletado.
- Itens que a API não encontra são consultados de novo a cada execução.
- As funções de limpeza por retenção existem, mas nenhum asset as chama.

## Próximos passos

1. Portar a camada gold para assets do Dagster, o que reativa as rotas de análise e o dashboard.
2. Recriar o agendamento da coleta e da retenção.
3. Guardar um snapshot por coleta (arquivo bronze com horário e chave `id` + data/hora na silver).
4. Adicionar testes das transformações e checagens de qualidade nos assets.
