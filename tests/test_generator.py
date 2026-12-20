"""Source generation is deterministic, including at batch boundaries."""

from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from sql_source.seed.generate import RetailGenerator, SeedConfig

SMALL = SeedConfig(customers=30, orders=101, year=2024, seed=300)


def collect(batch_size: int) -> tuple:
    data = RetailGenerator(SMALL)
    chunks = list(data.batches(batch_size))
    orders = [o for header, _ in chunks for o in header]
    items = [i for _, basket in chunks for i in basket]
    return data.stores, data.customers, data.products, orders, items


def test_generator_is_deterministic_across_batch_sizes():
    assert collect(1) == collect(33) == collect(1000)


@pytest.mark.parametrize("kwargs", [{"orders": 0}, {"customers": -1}, {"year": 9999}])
def test_invalid_config(kwargs):
    with pytest.raises(ValueError):
        SeedConfig(**kwargs)


def test_customer_and_order_integrity():
    stores, customers, products, orders, items = collect(30)
    assert len(stores) == 12
    assert len(customers) == len({c.email for c in customers}) == SMALL.customers
    assert all(c.email.endswith("@example.invalid") for c in customers)
    assert len(products) == len({p.sku for p in products}) == 240
    assert len({p.category_code for p in products}) == 8
    assert len(orders) == SMALL.orders
    assert [item.order_item_id for item in items] == list(range(1, len(items) + 1))
    baskets = defaultdict(list)
    for item in items:
        product = products[item.product_id - 1]
        assert item.unit_price == product.unit_price
        assert isinstance(item.unit_price, Decimal)
        assert 0 <= item.discount_amount <= item.quantity * item.unit_price
        assert item.discount_amount.as_tuple().exponent == -2
        baskets[item.order_id].append(item)
    for order in orders:
        customer = customers[order.customer_id - 1]
        store = stores[order.store_id - 1]
        assert customer.created_at <= order.ordered_at <= order.updated_at
        assert order.ordered_at.tzinfo == UTC
        assert order.ordered_at.astimezone(ZoneInfo(store.time_zone)).year == SMALL.year
        assert order.payment_method != "cash" or order.sales_channel == "in_store"
        lines = baskets[order.order_id]
        assert 1 <= len(lines) <= 10
        assert len({line.product_id for line in lines}) == len(lines)
        assert [line.line_number for line in lines] == list(range(1, len(lines) + 1))


def test_calendar_supports_leap_years():
    data = RetailGenerator(SMALL)
    assert len(data.days) == 366
    assert data.days[59] == datetime(2024, 2, 29, tzinfo=UTC).date()
