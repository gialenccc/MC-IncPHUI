"""Base state shared by the packaged mining servers."""
from collections import OrderedDict


class BranchServer:
    def __init__(self, cache_capacity=20000, reuse=True):
        if type(cache_capacity) is not int or cache_capacity < 0:
            raise ValueError("cache capacity must be a nonnegative integer")
        self.capacity, self.reuse = cache_capacity, reuse
        self.cache, self.context = OrderedDict(), None
