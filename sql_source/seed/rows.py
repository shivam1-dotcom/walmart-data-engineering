"""Named tuples also define the explicit column order for PostgreSQL COPY."""

from datetime import datetime
from decimal import Decimal
from typing import NamedTuple


class Store(NamedTuple):
    store_id: int
    store_number: str
    store_type: str
    city: str
    state_code: str
    postal_code: str
    time_zone: str
    created_at: datetime
    updated_at: datetime


class Customer(NamedTuple):
    customer_id: int
    first_name: str
    last_name: str
    email: str
    city: str
    state_code: str
    home_store_id: int
    is_member: bool
    created_at: datetime
    updated_at: datetime


class Product(NamedTuple):
    product_id: int
    sku: str
    product_name: str
    brand: str
    category_code: str
    unit_price: Decimal
    unit_cost: Decimal
    created_at: datetime
    updated_at: datetime


class Order(NamedTuple):
    order_id: int
    customer_id: int
    store_id: int
    ordered_at: datetime
    sales_channel: str
    payment_method: str
    status: str
    created_at: datetime
    updated_at: datetime


class OrderItem(NamedTuple):
    order_item_id: int
    order_id: int
    line_number: int
    product_id: int
    quantity: int
    unit_price: Decimal
    unit_cost: Decimal
    discount_amount: Decimal
    created_at: datetime
    updated_at: datetime
