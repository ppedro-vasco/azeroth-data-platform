"""Testa o SQL da camada gold em um PostgreSQL de verdade.

Defina TEST_DATABASE_URL (ex.: postgresql://usuario:senha@localhost:5333/banco).
Tudo roda em um schema temporário dentro de uma transação que é desfeita no fim.
"""
import os
from datetime import datetime, timedelta

import pytest
from sqlalchemy import create_engine, insert, text

from data_pipeline.assets.gold.queries import GOLD_QUERIES, rebuild_statements
from data_pipeline.utils.database import Auction, Base, ItemDimension

URL = os.getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not URL, reason="TEST_DATABASE_URL não definida")

START = datetime(2026, 1, 1, 10)
# Preço do item 1 em cada dia: estável e depois uma queda forte.
PRICES = [1000, 1010, 990, 1000, 500]


def auction(auction_id, at, price, quantity=10, item_id=1, time_left="VERY_LONG"):
    return {
        "id": auction_id,
        "snapshot_at": at,
        "snapshot_date": at.date(),
        "item_id": item_id,
        "quantity": quantity,
        "unit_price": price,
        "time_left": time_left,
    }


@pytest.fixture(scope="module")
def db():
    engine = create_engine(URL)
    with engine.connect() as connection:
        transaction = connection.begin()
        connection.execute(text("CREATE SCHEMA gold_test"))
        connection.execute(text("SET LOCAL search_path TO gold_test"))
        Base.metadata.create_all(connection)

        connection.execute(insert(ItemDimension).values(
            item_id=1, name="Erva", quality="Comum",
            item_class="Consumível", item_subclass="Erva",
        ))
        rows = []
        for day, price in enumerate(PRICES):
            at = START + timedelta(days=day)
            rows.append(auction(100 + day, at, price, quantity=90))
            rows.append(auction(200 + day, at, price * 2, quantity=10))
        # Segunda coleta no último dia: o leilão 104 (VERY_LONG) sumiu e o 204 ficou.
        last = START + timedelta(days=len(PRICES) - 1)
        rows.append(auction(204, last + timedelta(hours=1), 1000, quantity=10))
        connection.execute(insert(Auction), rows)

        for table in GOLD_QUERIES:
            for statement in rebuild_statements(table):
                connection.execute(text(statement))

        yield connection
        transaction.rollback()


def one(db, sql):
    return db.execute(text(sql)).mappings().one()


def test_resumo_diario_usa_a_ultima_coleta_do_dia(db):
    row = one(db, "SELECT * FROM gold_daily_market_summary WHERE snapshot_date = '2026-01-01'")
    assert (row["min_buyout"], row["max_buyout"], row["median_buyout"]) == (1000, 2000, 1500)
    assert row["quantity_available"] == 100
    last = one(db, "SELECT * FROM gold_daily_market_summary WHERE snapshot_date = '2026-01-05'")
    assert last["auction_count"] == 1


def test_historico_tem_uma_linha_por_coleta(db):
    assert one(db, "SELECT COUNT(*) AS n FROM gold_price_history")["n"] == len(PRICES) + 1


def test_oportunidade_compara_com_os_dias_anteriores(db):
    row = one(db, "SELECT * FROM gold_market_opportunities")
    assert str(row["snapshot_date"]) == "2026-01-05"
    # medianas anteriores: 1500, 1515, 1485, 1500 -> atual 1000
    assert row["avg_price_7d"] == 1500
    assert row["z_score"] < -1.5
    assert row["recommendation"] == "BUY"


def test_demanda_conta_leilao_que_sumiu_antes_de_expirar(db):
    row = one(db, "SELECT * FROM gold_item_demand WHERE snapshot_date = '2026-01-05'")
    # Só o 104: os que sumiram de um dia para o outro podem ter expirado.
    assert row["estimated_daily_sales"] == 90
    assert one(db, "SELECT COUNT(*) AS n FROM gold_item_demand")["n"] == 1


def test_concentracao_nao_trunca_a_porcentagem(db):
    row = one(db, "SELECT * FROM gold_market_concentration WHERE snapshot_date = '2026-01-01'")
    assert row["floor_concentration_pct"] == 90.0
    assert row["market_status"] == "HIGH_CONCENTRATION"


def test_indice_calcula_a_variacao_diaria(db):
    rows = db.execute(text("SELECT * FROM gold_market_index ORDER BY snapshot_date")).mappings().all()
    assert len(rows) == len(PRICES)
    assert rows[0]["inflation_pct_daily"] is None
    assert rows[1]["inflation_pct_daily"] == 1.0
