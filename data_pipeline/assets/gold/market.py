from dagster import AssetExecutionContext, MaterializeResult, asset
from sqlalchemy import text

from data_pipeline.assets.gold.queries import rebuild_statements
from data_pipeline.utils.postgres_client import PostgresClient


def _gold_asset(table: str, deps: list, description: str):
    @asset(name=table, deps=deps, group_name="gold", description=description)
    def _asset(context: AssetExecutionContext):
        with PostgresClient().engine.begin() as connection:
            for statement in rebuild_statements(table):
                connection.execute(text(statement))
            rows = connection.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()
        context.log.info(f"Tabela {table} recriada com {rows} linhas.")
        return MaterializeResult(metadata={"rows": rows})

    return _asset


_SILVER = ["silver_auctions", "dim_items"]

gold_daily_market_summary = _gold_asset(
    "gold_daily_market_summary", _SILVER, "Preço e oferta de cada item por dia"
)
gold_price_history = _gold_asset(
    "gold_price_history", _SILVER, "Evolução do preço de cada item a cada coleta"
)
gold_market_opportunities = _gold_asset(
    "gold_market_opportunities",
    ["gold_daily_market_summary"],
    "Itens baratos ou caros em relação aos 7 dias anteriores (z-score)",
)
gold_item_demand = _gold_asset(
    "gold_item_demand", _SILVER, "Vendas estimadas pelos leilões que sumiram entre coletas"
)
gold_market_concentration = _gold_asset(
    "gold_market_concentration", _SILVER, "Quanto da oferta está no menor preço"
)
gold_market_index = _gold_asset(
    "gold_market_index",
    ["gold_daily_market_summary"],
    "Índice de preços e variação diária",
)
