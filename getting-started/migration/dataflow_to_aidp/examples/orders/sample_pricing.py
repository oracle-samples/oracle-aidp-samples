"""Calculate line totals for orders.py and timestamps.py using sample_units.py.

build_archive.py places this module and its distribution metadata in archive.zip.
df2aidp reconstructs the sample_pricing wheel from those files.
"""

from sample_units import units


def total_cents(quantity, unit_price_cents):
    return units(quantity) * unit_price_cents
