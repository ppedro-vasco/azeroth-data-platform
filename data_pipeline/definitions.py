from dagster import Definitions, load_assets_from_modules

from data_pipeline.assets.bronze import ingestion
from data_pipeline.assets.silver import transformation, dimensions
from data_pipeline.assets.gold import market

bronze_assets = load_assets_from_modules([ingestion])
silver_assets = load_assets_from_modules([transformation, dimensions])
gold_assets = load_assets_from_modules([market])

defs = Definitions(
    assets=[*bronze_assets, *silver_assets, *gold_assets],
)