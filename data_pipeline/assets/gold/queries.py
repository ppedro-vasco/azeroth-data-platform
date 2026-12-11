"""SQL da camada gold. Cada consulta recria uma tabela a partir da silver.

Fica separado dos assets para poder ser testado direto no PostgreSQL.
A ordem do dicionário respeita as dependências entre as tabelas.
Preços em cobre (10.000 cobres = 1 ouro).
"""

# Última coleta de cada dia: é a "foto" do mercado naquele dia.
_LAST_SNAPSHOT_OF_DAY = """
    SELECT snapshot_date, MAX(snapshot_at) AS snapshot_at
    FROM silver_auctions
    GROUP BY snapshot_date
"""

GOLD_QUERIES = {
    "gold_daily_market_summary": f"""
        WITH last_snapshot AS ({_LAST_SNAPSHOT_OF_DAY})
        SELECT
            s.item_id,
            s.snapshot_date,
            COALESCE(d.name, 'Item ' || s.item_id) AS item_name,
            d.icon_url,
            MIN(s.unit_price) AS min_buyout,
            MAX(s.unit_price) AS max_buyout,
            (PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY s.unit_price))::bigint AS median_buyout,
            SUM(s.quantity)::bigint AS quantity_available,
            (SUM(s.quantity) * MIN(s.unit_price))::bigint AS market_cap,
            COALESCE(STDDEV(s.unit_price), 0)::float AS price_volatility,
            COUNT(*)::int AS auction_count
        FROM silver_auctions s
        JOIN last_snapshot l USING (snapshot_at)
        LEFT JOIN dim_items d ON d.item_id = s.item_id
        WHERE s.unit_price IS NOT NULL  -- leilões só com lance não têm preço
        GROUP BY s.item_id, s.snapshot_date, d.name, d.icon_url
    """,
    # Uma linha por item e por coleta. Abertura = mediana da coleta anterior.
    "gold_price_history": """
        WITH per_snapshot AS (
            SELECT
                item_id,
                snapshot_at AS snapshot_hour,
                (PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_price))::float AS median_price,
                MAX(unit_price) AS high_price,
                MIN(unit_price) AS low_price,
                AVG(unit_price)::float AS average_price,
                SUM(quantity)::bigint AS volume
            FROM silver_auctions
            WHERE unit_price IS NOT NULL
            GROUP BY item_id, snapshot_at
        )
        SELECT
            p.item_id,
            p.snapshot_hour,
            COALESCE(d.name, 'Item ' || p.item_id) AS item_name,
            COALESCE(
                LAG(p.median_price) OVER (PARTITION BY p.item_id ORDER BY p.snapshot_hour),
                p.median_price
            ) AS open_price,
            p.high_price,
            p.low_price,
            p.median_price AS close_price,
            p.average_price,
            p.volume
        FROM per_snapshot p
        LEFT JOIN dim_items d ON d.item_id = p.item_id
    """,
    # Compara a mediana do último dia com os 7 dias anteriores (sem incluir o
    # próprio dia). Exige pelo menos 3 dias de histórico.
    "gold_market_opportunities": """
        WITH stats AS (
            SELECT
                item_id,
                snapshot_date,
                item_name,
                icon_url,
                median_buyout AS current_price,
                (AVG(median_buyout) OVER previous_week)::float AS avg_price_7d,
                (STDDEV(median_buyout) OVER previous_week)::float AS std_dev_7d,
                COUNT(*) OVER previous_week AS history_days
            FROM gold_daily_market_summary
            WINDOW previous_week AS (
                PARTITION BY item_id
                ORDER BY snapshot_date
                RANGE BETWEEN INTERVAL '7 days' PRECEDING AND INTERVAL '1 day' PRECEDING
            )
        ),
        scored AS (
            SELECT *, (current_price - avg_price_7d) / NULLIF(std_dev_7d, 0) AS z_score
            FROM stats
            WHERE history_days >= 3
              AND snapshot_date = (SELECT MAX(snapshot_date) FROM gold_daily_market_summary)
        )
        SELECT
            item_id,
            snapshot_date,
            item_name,
            icon_url,
            current_price,
            avg_price_7d,
            std_dev_7d,
            z_score,
            CASE
                WHEN z_score <= -1.5 THEN 'BUY'
                WHEN z_score >= 1.5 THEN 'SELL'
                ELSE 'HOLD'
            END AS recommendation
        FROM scored
    """,
    # Venda estimada: leilão que sumiu entre duas coletas seguidas sem que desse
    # tempo de expirar (VERY_LONG tem mais de 12h pela frente; LONG, mais de 2h).
    # Coletas separadas por mais de 12h não são comparadas.
    "gold_item_demand": """
        WITH snapshots AS (
            SELECT snapshot_at, LEAD(snapshot_at) OVER (ORDER BY snapshot_at) AS next_at
            FROM (SELECT DISTINCT snapshot_at FROM silver_auctions) t
        ),
        sold AS (
            SELECT s.item_id, n.next_at::date AS snapshot_date, SUM(s.quantity) AS quantity
            FROM silver_auctions s
            JOIN snapshots n ON n.snapshot_at = s.snapshot_at
            LEFT JOIN silver_auctions nx ON nx.id = s.id AND nx.snapshot_at = n.next_at
            WHERE n.next_at IS NOT NULL
              AND nx.id IS NULL
              AND n.next_at - s.snapshot_at <= CASE s.time_left
                  WHEN 'VERY_LONG' THEN INTERVAL '12 hours'
                  WHEN 'LONG' THEN INTERVAL '2 hours'
              END
            GROUP BY 1, 2
        ),
        stock AS (
            SELECT item_id, snapshot_date, AVG(quantity) AS quantity
            FROM (
                SELECT item_id, snapshot_date, snapshot_at, SUM(quantity) AS quantity
                FROM silver_auctions
                GROUP BY 1, 2, 3
            ) per_snapshot
            GROUP BY 1, 2
        ),
        compared_days AS (
            SELECT DISTINCT next_at::date AS snapshot_date FROM snapshots
            WHERE next_at - snapshot_at <= INTERVAL '12 hours'
        ),
        demand AS (
            SELECT
                item_id,
                snapshot_date,
                COALESCE(sold.quantity, 0) AS sales,
                COALESCE(stock.quantity, 0) AS avg_stock
            FROM stock
            FULL JOIN sold USING (item_id, snapshot_date)
        )
        SELECT
            m.item_id,
            m.snapshot_date,
            COALESCE(d.name, 'Item ' || m.item_id) AS item_name,
            d.icon_url,
            m.sales::bigint AS estimated_daily_sales,
            m.avg_stock::float AS avg_daily_stock,
            (100.0 * m.sales / NULLIF(m.avg_stock, 0))::float AS turnover_percentage
        FROM demand m
        JOIN compared_days USING (snapshot_date)
        LEFT JOIN dim_items d ON d.item_id = m.item_id
    """,
    "gold_market_concentration": f"""
        WITH last_snapshot AS ({_LAST_SNAPSHOT_OF_DAY}),
        offers AS (
            SELECT
                s.item_id,
                s.snapshot_date,
                s.quantity,
                s.unit_price,
                MIN(s.unit_price) OVER (PARTITION BY s.item_id, s.snapshot_date) AS floor_price
            FROM silver_auctions s
            JOIN last_snapshot l USING (snapshot_at)
            WHERE s.unit_price IS NOT NULL
        ),
        totals AS (
            SELECT
                item_id,
                snapshot_date,
                SUM(quantity) AS total_quantity,
                COALESCE(SUM(quantity) FILTER (WHERE unit_price = floor_price), 0) AS floor_quantity
            FROM offers
            GROUP BY 1, 2
        )
        SELECT
            t.item_id,
            t.snapshot_date,
            COALESCE(d.name, 'Item ' || t.item_id) AS item_name,
            d.icon_url,
            t.total_quantity::bigint AS total_market_quantity,
            t.floor_quantity::bigint AS quantity_at_floor,
            (100.0 * t.floor_quantity / NULLIF(t.total_quantity, 0))::float AS floor_concentration_pct,
            CASE
                WHEN t.total_quantity < 50 THEN 'SCARCE_SUPPLY'
                WHEN t.floor_quantity > 0.8 * t.total_quantity THEN 'HIGH_CONCENTRATION'
                ELSE 'HEALTHY'
            END AS market_status
        FROM totals t
        LEFT JOIN dim_items d ON d.item_id = t.item_id
    """,
    # Cesta: até 100 itens presentes em todos os dias, os de maior oferta média.
    "gold_market_index": """
        WITH basket AS (
            SELECT item_id
            FROM gold_daily_market_summary
            GROUP BY item_id
            HAVING COUNT(*) = (SELECT COUNT(DISTINCT snapshot_date) FROM gold_daily_market_summary)
            ORDER BY AVG(quantity_available) DESC, item_id
            LIMIT 100
        ),
        daily AS (
            SELECT
                s.snapshot_date,
                COUNT(*)::int AS items_in_index,
                SUM(s.median_buyout)::float AS index_value
            FROM gold_daily_market_summary s
            JOIN basket USING (item_id)
            GROUP BY s.snapshot_date
        )
        SELECT
            snapshot_date,
            items_in_index,
            index_value,
            ROUND(
                (100 * (index_value / NULLIF(LAG(index_value) OVER (ORDER BY snapshot_date), 0) - 1))::numeric,
                2
            )::float AS inflation_pct_daily
        FROM daily
    """,
}


def rebuild_statements(table):
    """Comandos que recriam a tabela; devem rodar na mesma transação."""
    return [
        f"DROP TABLE IF EXISTS {table}",
        f"CREATE TABLE {table} AS {GOLD_QUERIES[table]}",
    ]
