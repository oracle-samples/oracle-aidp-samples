"""Calculate prediction errors for random_forest.py on Spark workers.

The ZIP carries this sample module and its distribution metadata so df2aidp
can reconstruct its wheel. [Full archive inventory](archive-contents.txt).
"""


def absolute_error(actual, prediction):
    return abs(actual - prediction)
