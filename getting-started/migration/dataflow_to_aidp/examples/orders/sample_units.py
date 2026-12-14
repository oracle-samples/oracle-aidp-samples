"""Quantity checks shared by the sample pricing functions."""


def units(quantity):
    if type(quantity) is not int or quantity < 0:
        raise ValueError("Quantity must be a nonnegative integer.")
    return quantity
