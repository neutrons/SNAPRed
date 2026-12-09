from typing import Dict, List, Optional

from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.DataSource import DataSource
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution
from snapred.meta.Config import Config


class DataSourceRegistry:
    """
    The sources of one product at one resolution.

    The order in which they are tried is set by `dataSources.<product>.<resolution>`.
    """

    def __init__(self, resolution: Resolution, sources: List[DataSource], product: Product):
        for source in sources:
            if source.provides != resolution or source.product != product:
                raise RuntimeError(
                    f"implementation error: the '{source.kind}' source provides {source.provides} "
                    f"{source.product} data, not {resolution} {product} data"
                )
        self.resolution = resolution
        self.product = product
        self.sources: Dict[DataSourceKind, DataSource] = {source.kind: source for source in sources}

    @property
    def configKey(self) -> str:
        return f"dataSources.{self.product}.{self.resolution}"

    def ordered(self) -> List[DataSource]:
        """The sources, in the configured order."""
        order = []
        key = self.configKey
        for kind in Config[key]:
            source = self.sources.get(DataSourceKind(kind))
            if source is None:
                raise RuntimeError(
                    f"configuration error: '{key}' lists '{kind}', "
                    f"which is not a source of {self.resolution} {self.product} data"
                )
            order.append(source)
        return order

    def select(self, item: GroceryListItem) -> Optional[DataSource]:
        """
        The source to use for the item: the source that is exclusive for it, if there is one; otherwise,
        the first available source, in the configured order.  `None` if no source is available.

        A source that is exclusive for the item, but that is not configured, is a configuration error:
        the item requires that source, and no other source may stand in for it.
        """
        ordered = self.ordered()
        exclusive = next((source for source in ordered if source.exclusiveFor(item)), None)
        if exclusive is not None:
            return exclusive
        unlisted = next(
            (source for source in self.sources.values() if source not in ordered and source.exclusiveFor(item)),
            None,
        )
        if unlisted is not None:
            raise RuntimeError(
                f"configuration error: the '{unlisted.kind}' source of {self.resolution} {self.product} data "
                f"is required for run '{item.runNumber}', but '{self.configKey}' does not list it"
            )
        return next((source for source in ordered if source.available(item)), None)
