"""Calculate each order line in whole cents."""

from sample_units import units


def total_cents(quantity, unit_price_cents):
    return units(quantity) * unit_price_cents
