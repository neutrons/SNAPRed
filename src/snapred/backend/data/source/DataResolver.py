from dataclasses import replace
from typing import Optional

from snapred.backend.dao.ingredients import GroceryListItem
from snapred.backend.data.source.DataCache import DataCache
from snapred.backend.data.source.DataSourceRegistry import DataSourceRegistry
from snapred.backend.data.source.ProvenanceTags import ProvenanceTags
from snapred.backend.data.source.SourcedData import CACHED_LOADER, SourcedData
from snapred.backend.data.source.WorkspaceOperations import WorkspaceOperations


class DataResolver:
    """
    Produces the data of one product, at one resolution, for a grocery-list item, from a registry of named sources.

    1. The registry selects the source (see `DataSourceRegistry.select`).
    2. That source locates the data, and so names the workspace.  If it has no such data for the item, there is
       no data (`None`).
    3. Given that name, the cache decides the name to use.  If it has that workspace, it is reused.  Otherwise,
       the source loads it, under that name.  A load that fails leaves nothing behind under that name, so that
       a partial result is never reused as cached data.

    A workspace that has logs is tagged with its provenance, as the `dataSource` workspace metadata.
    (A table workspace has no logs: its provenance is only returned.)  Any workspace that the source loaded with
    the data is tagged, and cached, as well.
    """

    def __init__(self, sources: DataSourceRegistry, cache: DataCache, workspaceOps: WorkspaceOperations):
        self.sources = sources
        self.cache = cache
        self.workspaceOps = workspaceOps
        self.provenance = ProvenanceTags(workspaceOps)

    @property
    def resolution(self):
        return self.sources.resolution

    def resolve(self, item: GroceryListItem) -> Optional[SourcedData]:
        if item.useLiteMode != self.resolution.useLiteMode:
            raise RuntimeError(
                f"implementation error: the resolver of {self.resolution} {self.sources.product} data "
                f"was asked for lite mode: {item.useLiteMode}"
            )
        source = self.sources.select(item)
        if source is None:
            raise RuntimeError(
                f"No source of {self.resolution} {self.sources.product} data is available for run '{item.runNumber}'"
            )

        location = source.locate(item)
        if location is None:
            return None
        workspace, cached = self.cache.lookup(item, location.workspace)
        if cached:
            return SourcedData(
                workspace=workspace,
                loader=CACHED_LOADER,
                resolution=self.resolution,
                provenance=self.provenance.read(workspace),
            )
        if workspace != location.workspace:
            # The cache names the workspace: the data is loaded under that name.
            location = replace(location, workspace=workspace)
        self.cache.beforeLoad(item, workspace)
        data = None
        try:
            data = source.loadFrom(item, location)
            for loaded in (data.workspace, *data.alsoLoaded):
                self.provenance.write(loaded, data)
                self.cache.record(item, loaded)
        except Exception:
            # Nothing from a failed load may be reused as cached data.
            self.cache.discard(workspace)
            if data is not None:
                # The load succeeded, so its companions are in the ADS: tagging or recording them failed.
                for companion in data.alsoLoaded:
                    self.cache.discard(companion)
            raise
        return data
