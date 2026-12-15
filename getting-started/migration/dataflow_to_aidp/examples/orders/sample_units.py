"""Check quantities for sample_pricing.py in orders.py and timestamps.py.

build_archive.py includes this module in site-packages and in the original
sample_units wheel under python/lib/user/. df2aidp can reuse that wheel.
"""


def units(quantity):
    if type(quantity) is not int or quantity < 0:
        raise ValueError("Quantity must be a nonnegative integer.")
    return quantity
