"""Fictional store locations and product ranges. Prices are in US cents."""

from typing import NamedTuple


class Location(NamedTuple):
    city: str
    state: str
    postal_code: str
    time_zone: str


LOCATIONS = (
    Location("Bentonville", "AR", "72712", "America/Chicago"),
    Location("Dallas", "TX", "75201", "America/Chicago"),
    Location("Austin", "TX", "78701", "America/Chicago"),
    Location("Orlando", "FL", "32801", "America/New_York"),
    Location("Atlanta", "GA", "30303", "America/New_York"),
    Location("Columbus", "OH", "43215", "America/New_York"),
    Location("Denver", "CO", "80202", "America/Denver"),
    Location("Phoenix", "AZ", "85004", "America/Phoenix"),
    Location("Sacramento", "CA", "95814", "America/Los_Angeles"),
    Location("Seattle", "WA", "98101", "America/Los_Angeles"),
    Location("Raleigh", "NC", "27601", "America/New_York"),
    Location("Worcester", "MA", "01608", "America/New_York"),
)


class Department(NamedTuple):
    code: str
    weight: int
    brands: tuple[str, ...]
    items: tuple[tuple[str, int], ...]


DEPARTMENTS = (
    Department(
        "GROCERY",
        40,
        ("Valley Mill", "Amber Grove", "Brook Pantry", "Sunny Acres", "Daily Basket"),
        (
            ("Whole Milk 1 gal", 348),
            ("Brown Rice 2 lb", 232),
            ("Large Eggs 12 ct", 375),
            ("Oat Cereal 18 oz", 426),
            ("Wheat Bread 20 oz", 258),
            ("Pasta 16 oz", 146),
        ),
    ),
    Department(
        "BEVERAGES",
        15,
        ("Lake Rise", "Creek Spring", "Citrus Yard", "Rainwell", "Orchard Run"),
        (
            ("Water 24 pack", 498),
            ("Orange Juice 52 oz", 438),
            ("Coffee 12 oz", 975),
            ("Green Tea 20 ct", 348),
            ("Sparkling Water 8 pack", 412),
            ("Lemonade 64 oz", 296),
        ),
    ),
    Department(
        "HOUSEHOLD",
        13,
        ("Cloud Linen", "Bright Field", "Clear Day", "Blue Pine", "Hearth Light"),
        (
            ("Laundry Liquid 64 oz", 1188),
            ("Paper Towels 6 rolls", 896),
            ("Dish Soap 24 oz", 322),
            ("Trash Bags 40 ct", 928),
            ("Facial Tissue 3 boxes", 564),
            ("Sponges 4 ct", 296),
        ),
    ),
    Department(
        "PERSONAL_CARE",
        10,
        ("Palm Dew", "Cedar Mist", "Leaf & Sun", "Quiet Bay", "Willow Rain"),
        (
            ("Shampoo 18 oz", 572),
            ("Toothpaste 6 oz", 346),
            ("Hand Soap 11 oz", 278),
            ("Body Wash 22 oz", 658),
            ("Lotion 16 oz", 772),
            ("Toothbrush 2 pack", 424),
        ),
    ),
    Department(
        "APPAREL",
        7,
        ("Elm Trail", "Urban Pier", "Timber Plain", "Thread Lane", "Ridge Walk"),
        (
            ("Crew Socks 6 pairs", 958),
            ("Cotton Tee", 880),
            ("Hoodie", 2198),
            ("Denim Jeans", 2398),
            ("Running Shorts", 1348),
            ("Fleece Jacket", 2898),
        ),
    ),
    Department(
        "HOME",
        6,
        ("Linen Harbor", "Stone Hearth", "Porch & Pine", "Home Harbor", "Woodland Room"),
        (
            ("Bath Towel", 698),
            ("Mixing Bowl Set", 1298),
            ("Bed Pillow", 998),
            ("Storage Bin 18 gal", 848),
            ("Frying Pan 10 in", 1798),
            ("Table Lamp", 2188),
        ),
    ),
    Department(
        "ELECTRONICS",
        4,
        ("North Circuit", "Signal Loom", "Copper Beam", "Metro Pulse", "Peak Audio"),
        (
            ("USB-C Cable", 798),
            ("Wireless Mouse", 1498),
            ("Earbuds", 2498),
            ("Portable Charger", 2198),
            ("Bluetooth Speaker", 4498),
            ("Monitor 24 in", 11998),
        ),
    ),
    Department(
        "PETS",
        5,
        ("Paw Orchard", "Happy Whisker", "Tail & Field", "Pet Brook", "Clover Paws"),
        (
            ("Dry Dog Food 15 lb", 2198),
            ("Cat Treats 6 oz", 438),
            ("Cat Litter 20 lb", 1198),
            ("Dog Toy", 688),
            ("Pet Shampoo 16 oz", 784),
            ("Food Bowl", 598),
        ),
    ),
)
