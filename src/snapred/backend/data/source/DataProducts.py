from typing import Dict, List, Optional, Tuple

from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.DataCache import ResidentDataCache
from snapred.backend.data.source.DataResolver import DataResolver
from snapred.backend.data.source.DataSource import DataSource
from snapred.backend.data.source.DataSourceRegistry import DataSourceRegistry
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.backend.data.source.SourcedData import SourcedData
from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations


class DataProducts:
    """
    The registry and the resolver of each product, at each resolution that it has.

    It does not decide which products there are, or which sources and cache each one has: its owner adds them.
    """

    def __init__(self, workspaceOps: WorkspaceOperations):
        self.workspaceOps = workspaceOps
        self._registries: Dict[Tuple[Product, Resolution], DataSourceRegistry] = {}
        self._resolvers: Dict[Tuple[Product, Resolution], DataResolver] = {}

    def add(self, product: Product, resolution: Resolution, sources: List[DataSource], cache: ResidentDataCache):
        """
        Add a product at a resolution, with its sources and its cache.  The registry orders the sources as
        configured.
        """
        key = (product, resolution)
        if key in self._resolvers:
            raise RuntimeError(f"implementation error: '{product}' at {resolution} resolution is already added")
        registry = DataSourceRegistry(resolution, sources, product=product)
        self._registries[key] = registry
        self._resolvers[key] = DataResolver(registry, cache, self.workspaceOps)

    def registry(self, product: Product, resolution: Resolution) -> DataSourceRegistry:
        return self._registries[self._key(product, resolution)]

    def resolver(self, product: Product, resolution: Resolution) -> DataResolver:
        return self._resolvers[self._key(product, resolution)]

    def _key(self, product: Product, resolution: Resolution) -> Tuple[Product, Resolution]:
        key = (product, resolution)
        if key not in self._resolvers:
            raise RuntimeError(f"'{product}' has no sources at {resolution} resolution")
        return key

    def resolve(self, product: Product, item: GroceryListItem) -> Optional[SourcedData]:
        """The product's data for the item, at the item's resolution: `None` if its source has no such data."""
        return self.resolver(product, Resolution.fromLiteMode(item.useLiteMode)).resolve(item)
