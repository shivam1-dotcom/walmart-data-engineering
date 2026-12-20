"""Generate reproducible, synthetic retail data without a database connection."""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from itertools import accumulate
from random import Random
from zoneinfo import ZoneInfo

from faker import Faker

from .catalog import DEPARTMENTS, LOCATIONS
from .rows import Customer, Order, OrderItem, Product, Store

CENT = Decimal("0.01")
HOURLY_WEIGHTS = (2, 3, 4, 5, 6, 7, 7, 6, 6, 7, 9, 10, 9, 7, 5, 3)


@dataclass(frozen=True)
class SeedConfig:
    customers: int = 2_000
    orders: int = 20_000
    year: int = 2025
    seed: int = 42

    def __post_init__(self) -> None:
        if self.customers < 1 or self.orders < 1:
            raise ValueError("Customer and order counts must both be positive.")
        if not 2000 <= self.year < datetime.now(UTC).year:
            raise ValueError("Use a completed sales year from 2000 onward.")


def money(cents: int) -> Decimal:
    return Decimal(cents).scaleb(-2)


def day_weight(day: date) -> int:
    # Stronger weekends and holiday trading. These are illustrative assumptions.
    weight = 15 if day.weekday() >= 5 else 10
    if day.month == 11 and day.weekday() == 4 and 23 <= day.day <= 29:
        return weight * 3
    return weight * 2 if day.month in (11, 12) else weight


class RetailGenerator:
    def __init__(self, config: SeedConfig):
        self.config = config
        self.rng = Random(config.seed)  # noqa: S311 - reproducible synthetic records
        self.fake = Faker("en_US")
        self.fake.seed_instance(config.seed)
        self.start = datetime(config.year, 1, 1, tzinfo=UTC)
        self.stop = self.start.replace(year=config.year + 1)
        self.stores = list(self._stores())
        self.customers = list(self._customers())
        self.products = list(self._products())
        self.zones = [ZoneInfo(s.time_zone) for s in self.stores]
        self.days = [
            self.start.date() + timedelta(days=n) for n in range((self.stop - self.start).days)
        ]
        self.day_weights = list(accumulate(map(day_weight, self.days)))
        weights = {dept.code: dept.weight for dept in DEPARTMENTS}
        self.sku_weights = list(accumulate(weights[p.category_code] for p in self.products))

    def _stores(self) -> Iterator[Store]:
        for key, location in enumerate(LOCATIONS, 1):
            opened = self.start - timedelta(days=self.rng.randint(1600, 6000))
            kind = "neighborhood_market" if key % 3 == 0 else "supercenter"
            yield Store(key, f"WM-{key:04}", kind, *location, opened, opened)

    def _customers(self) -> Iterator[Customer]:
        for key in range(1, self.config.customers + 1):
            store = self.rng.choice(self.stores)
            joined = self.start - timedelta(days=self.rng.randint(1, 1095))
            yield Customer(
                key,
                self.fake.first_name(),
                self.fake.last_name(),
                f"shopper{key:06}@example.invalid",
                store.city,
                store.state_code,
                store.store_id,
                self.rng.random() < 0.27,
                joined,
                joined,
            )

    def _products(self) -> Iterator[Product]:
        key = 0
        for department in DEPARTMENTS:
            for name, base_cents in department.items:
                for brand, factor in zip(department.brands, [85, 95, 100, 110, 125], strict=True):
                    key += 1
                    cents = (base_cents * factor + 50) // 100
                    cost = cents * self.rng.randint(58, 84) // 100
                    added = self.start - timedelta(days=self.rng.randint(1, 730))
                    yield Product(
                        key,
                        f"SKU-{key:06}",
                        name,
                        brand,
                        department.code,
                        money(cents),
                        money(cost),
                        added,
                        added,
                    )

    def _order(self, key: int) -> Order:
        rng = self.rng
        customer = rng.choice(self.customers)
        store_id = customer.home_store_id
        day = rng.choices(self.days, cum_weights=self.day_weights)[0]
        hour = rng.choices(range(7, 23), weights=HOURLY_WEIGHTS)[0]
        local = datetime(
            day.year,
            day.month,
            day.day,
            hour,
            rng.randrange(60),
            rng.randrange(60),
            tzinfo=self.zones[store_id - 1],
        )
        placed = local.astimezone(UTC)
        channel = rng.choices(
            ["in_store", "pickup", "delivery"],
            [54, 21, 25] if customer.is_member else [77, 17, 6],
        )[0]
        payment = rng.choices(
            ["credit_card", "debit_card", "digital_wallet", "gift_card", "cash"],
            [32, 30, 16, 4, 18 if channel == "in_store" else 0],
        )[0]
        delay = rng.randint(1, 5) if channel == "in_store" else rng.randint(30, 1440)
        status = rng.choices(["completed", "cancelled", "returned"], [94, 2, 4])[0]
        if status == "returned":
            delay += rng.randint(1, 21) * 1440
        changed = placed + timedelta(minutes=delay)
        cutoff = self.stop.replace(tzinfo=self.zones[store_id - 1]).astimezone(UTC)
        if changed >= cutoff:
            if status == "returned" and placed + timedelta(minutes=5) < cutoff:
                status, changed = "completed", placed + timedelta(minutes=5)
            else:
                status, changed = "pending", placed
        return Order(
            key, customer.customer_id, store_id, placed, channel, payment, status, placed, changed
        )

    def _basket(self, order: Order, first_key: int) -> Iterator[OrderItem]:
        rng = self.rng
        size = rng.choices(range(1, 11), [14, 17, 17, 14, 12, 9, 7, 5, 3, 2])[0]
        picked: dict[int, Product] = {}
        while len(picked) < size:
            product = rng.choices(self.products, cum_weights=self.sku_weights)[0]
            picked[product.product_id] = product
        for line, product in enumerate(picked.values(), 1):
            quantity = rng.choices([1, 2, 3, 4], [68, 22, 7, 3])[0]
            rate = rng.choices([0, 5, 10, 15, 20], [76, 7, 9, 5, 3])[0]
            discount = (product.unit_price * quantity * rate / 100).quantize(CENT, ROUND_HALF_UP)
            yield OrderItem(
                first_key + line - 1,
                order.order_id,
                line,
                product.product_id,
                quantity,
                product.unit_price,
                product.unit_cost,
                discount,
                order.created_at,
                order.created_at,
            )

    def batches(self, batch_size: int = 1000) -> Iterator[tuple[list[Order], list[OrderItem]]]:
        """Bound order memory while keeping an entire basket in a single batch."""
        if batch_size < 1:
            raise ValueError("Batch size must be positive.")
        item_key = 1
        for start in range(1, self.config.orders + 1, batch_size):
            orders, items = [], []
            for key in range(start, min(start + batch_size, self.config.orders + 1)):
                order = self._order(key)
                orders.append(order)
                basket = list(self._basket(order, item_key))
                items.extend(basket)
                item_key += len(basket)
            yield orders, items
