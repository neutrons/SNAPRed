from typing import Dict, List, Optional, Tuple

from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.DataCache import ResidentDataCache
from snapred.backend.data.source.DataResolver import DataResolver
from snapred.backend.data.source.DataSourceRegistry import DataSourceRegistry
from snapred.backend.data.source.NamedDataSource import NamedDataSource
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.backend.data.source.SourcedData import SourcedData
from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations
from snapred.meta.mantid.WorkspaceNameGenerator import WorkspaceName


class DataProducts:
    """
    The resolver of each product, at each resolution that it has.

    It does not decide which products there are, or which sources and cache each one has: its owner adds them.
    Neutron data is not one of these products: it has its own resolver (see `NeutronDataSources`).
    """

    def __init__(self, workspaceOps: WorkspaceOperations):
        self.workspaceOps = workspaceOps
        self._resolvers: Dict[Tuple[Product, Resolution], DataResolver] = {}

    def add(self, product: Product, resolution: Resolution, sources: List[NamedDataSource], cache: ResidentDataCache):
        """
        Add a product at a resolution, with its sources and its cache.  The registry orders the sources as
        configured.
        """
        if product == Product.NEUTRON:
            raise RuntimeError(f"implementation error: '{product}' data has its own resolver")
        for source in sources:
            if not isinstance(source, NamedDataSource):
                raise RuntimeError(f"implementation error: the '{source.kind}' source does not name its workspace")
        key = (product, resolution)
        if key in self._resolvers:
            raise RuntimeError(f"implementation error: '{product}' at {resolution} resolution is already added")
        self._resolvers[key] = DataResolver(DataSourceRegistry(resolution, sources, product), cache, self.workspaceOps)

    def registry(self, product: Product, resolution: Resolution) -> DataSourceRegistry:
        return self.resolver(product, resolution).sources

    def resolver(self, product: Product, resolution: Resolution) -> DataResolver:
        try:
            return self._resolvers[(product, resolution)]
        except KeyError:
            raise RuntimeError(f"'{product}' has no sources at {resolution} resolution") from None

    def resolve(self, product: Product, item: GroceryListItem) -> Optional[SourcedData]:
        """The product's data for the item, at the item's resolution: `None` if its source has no such data."""
        return self.resolver(product, Resolution.fromLiteMode(item.useLiteMode)).resolve(item)

    def resolveRequired(self, product: Product, item: GroceryListItem) -> SourcedData:
        """As `resolve`, for a product that the item requires: its absence is an error."""
        data = self.resolve(product, item)
        if data is None:
            raise RuntimeError(
                f"There is no {Resolution.fromLiteMode(item.useLiteMode)} {product} data for run '{item.runNumber}'"
            )
        return data

    def _caches(self) -> List[ResidentDataCache]:
        # Products may share a cache: each is listed once.
        caches = []
        for resolver in self._resolvers.values():
            if not any(resolver.cache is cache for cache in caches):
                caches.append(resolver.cache)
        return caches

    def cachedWorkspaces(self) -> List[WorkspaceName]:
        return [workspace for cache in self._caches() for workspace in cache.cachedWorkspaces()]

    def rebuildCaches(self):
        """Make each cache consistent with the ADS."""
        for cache in self._caches():
            cache.rebuild()
