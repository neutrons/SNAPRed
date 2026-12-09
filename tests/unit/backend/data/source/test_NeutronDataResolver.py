from contextlib import ExitStack
from unittest import mock

import pytest
import util.neutron_workspace_names as names
from util.Config_helpers import Config_override

from snapred.backend.dao.ingredients.GroceryListItem import GroceryListItem
from snapred.backend.dao.WorkspaceMetadata import UNSET, WorkspaceMetadata
from snapred.backend.data.source.DataSource import DataSource
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.DataSourceRegistry import DataSourceRegistry
from snapred.backend.data.source.LiteConversionSource import LiteConversionSource
from snapred.backend.data.source.NeutronDataCache import NeutronDataCache
from snapred.backend.data.source.NeutronDataResolver import NeutronDataResolver
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution

ThisModule = "snapred.backend.data.source.ProvenanceTags."
RUN_NUMBER = "12345"
K = DataSourceKind


class FakeSource(DataSource):
    def __init__(self, kind, provides, available=True, cacheable=True, exclusive=False):
        super().__init__(provides=provides, product=Product.NEUTRON)
        self._kind = kind
        self._available = available
        self._exclusive = exclusive
        self.cacheable = cacheable
        self.loads = []

    @property
    def kind(self):
        return self._kind

    def available(self, item):  # noqa: ARG002
        return self._available

    def exclusiveFor(self, item):  # noqa: ARG002
        return self._exclusive

    def load(self, item, outputWorkspace):  # noqa: ARG002
        self.loads.append(outputWorkspace)
        return self._sourced(outputWorkspace, f"load:{self.kind}")


class Harness:
    def __init__(self, sources, native=("registered", "nexusFile", "live"), lite=("liteFile", "liteConversion")):
        self.ads = {}
        self.tags = {}
        self.workspaceOps = mock.Mock()
        self.workspaceOps.workspaceDoesExist.side_effect = lambda name: name in self.ads

        # As in the ADS, a clone or rename keeps the workspace's logs: here, its provenance tag.
        def clone(name, copy):
            self.ads[copy] = self.ads[name]
            if name in self.tags:
                self.tags[copy] = self.tags[name]
            return copy

        def rename(old, new):
            self.ads[new] = self.ads.pop(old)
            if old in self.tags:
                self.tags[new] = self.tags.pop(old)
            return new

        self.workspaceOps.getCloneOfWorkspace.side_effect = clone
        self.workspaceOps.renameWorkspace.side_effect = rename

        self.cache = NeutronDataCache(self.workspaceOps)
        self.sources = {source.kind: source for source in sources}
        for source in sources:
            # Loading a workspace puts it into the fake ADS.
            original = source.load

            def load(item, outputWorkspace, original=original):
                data = original(item, outputWorkspace)
                self.ads[outputWorkspace] = None
                return data

            source.load = load

        # The lite-mode conversion is the real one, without the conversion itself:
        #   it obtains its native data from the native sources.
        self.nativeSources = DataSourceRegistry(
            Resolution.NATIVE, [s for s in sources if s.provides == Resolution.NATIVE], Product.NEUTRON
        )
        self.liteConversion = LiteConversionSource(self.nativeSources, self.cache, self.workspaceOps)

        # The conversion writes its output workspace, from its input workspace.
        def convert(inputWorkspace, outputWorkspace, export):  # noqa: ARG001
            self.ads[outputWorkspace] = None

        self.liteConversion._convert = mock.Mock(side_effect=convert)
        self.sources[K.LITE_CONVERSION] = self.liteConversion
        self.liteSources = DataSourceRegistry(
            Resolution.LITE,
            [s for s in sources if s.provides == Resolution.LITE] + [self.liteConversion],
            Product.NEUTRON,
        )
        self.resolver = NeutronDataResolver(self.nativeSources, self.cache, self.workspaceOps)
        self.liteResolver = NeutronDataResolver(self.liteSources, self.cache, self.workspaceOps)

        self._stack = ExitStack()
        self._stack.enter_context(Config_override("dataSources.neutron.native", list(native)))
        self._stack.enter_context(Config_override("dataSources.neutron.lite", list(lite)))
        mockMetadataService = self._stack.enter_context(mock.patch(ThisModule + "WorkspaceMetadataService"))
        self.metadata = mockMetadataService.return_value
        self.metadata.writeWorkspaceMetadata.side_effect = lambda ws, md: self.tags.__setitem__(ws, md.dataSource)
        self.metadata.readMetadataTag.side_effect = lambda ws, _name: self.tags.get(ws, UNSET)

    def close(self):
        self._stack.close()


def standardSources(fileAvailable=True, liveAvailable=True, liteFileAvailable=False, registered=False):
    return [
        FakeSource(K.REGISTERED, Resolution.NATIVE, available=registered, cacheable=False, exclusive=registered),
        FakeSource(K.NEXUS_FILE, Resolution.NATIVE, available=fileAvailable),
        FakeSource(K.LIVE, Resolution.NATIVE, available=liveAvailable, cacheable=False),
        FakeSource(K.LITE_FILE, Resolution.LITE, available=liteFileAvailable),
    ]


@pytest.fixture
def harness(request):
    h = Harness(**getattr(request, "param", {"sources": standardSources()}))
    yield h
    h.close()


def item(useLiteMode=False) -> GroceryListItem:
    return GroceryListItem(workspaceType="neutron", runNumber=RUN_NUMBER, useLiteMode=useLiteMode)


def test_first_available_source_in_order(harness):
    data = harness.resolver.resolve(item())
    assert data.provenance == [K.NEXUS_FILE]
    assert data.workspace == names.plain(RUN_NUMBER, False)
    assert harness.sources[K.LIVE].loads == []
    harness.metadata.writeWorkspaceMetadata.assert_called_once_with(
        data.workspace, WorkspaceMetadata(dataSource="nexusFile")
    )


@pytest.mark.parametrize("harness", [{"sources": standardSources(fileAvailable=False)}], indirect=True)
def test_unavailable_source_is_skipped(harness):
    data = harness.resolver.resolve(item())
    assert data.provenance == [K.LIVE]


@pytest.mark.parametrize("harness", [{"sources": standardSources(), "native": ("live", "nexusFile")}], indirect=True)
def test_order_is_configured(harness):
    assert harness.resolver.resolve(item()).provenance == [K.LIVE]


@pytest.mark.parametrize(
    "harness", [{"sources": standardSources(fileAvailable=False, liveAvailable=False)}], indirect=True
)
def test_no_source_available(harness):
    with pytest.raises(RuntimeError, match=r"is not present on disk, and no live-data connection is available"):
        harness.resolver.resolve(item())


@pytest.mark.parametrize(
    "harness", [{"sources": standardSources(), "native": ("nexusFile", "liteFile")}], indirect=True
)
def test_misconfigured_order(harness):
    with pytest.raises(RuntimeError, match=r"lists 'liteFile', which is not a source of native neutron data"):
        harness.resolver.resolve(item())


def test_resolution_of_item_is_checked(harness):
    with pytest.raises(RuntimeError, match=r"the resolver of native data was asked for lite data"):
        harness.resolver.fetchSingleUse(item(True))
    with pytest.raises(RuntimeError, match=r"the resolver of lite data was asked for native data"):
        harness.liteResolver.fetchCached(item())


def test_lite_conversion_obtains_native_data(harness):
    data = harness.liteResolver.resolve(item(True))
    assert data.provenance == [K.NEXUS_FILE, K.LITE_CONVERSION]
    assert data.workspace == names.plain(RUN_NUMBER, True)
    assert data.resolution == Resolution.LITE
    assert data.derivedFrom.workspace == names.plain(RUN_NUMBER, False)
    assert data.derivedFrom.resolution == Resolution.NATIVE
    assert harness.sources[K.NEXUS_FILE].loads == [names.plain(RUN_NUMBER, False)]
    # The native data is converted into the lite-mode workspace: it is not copied.
    harness.workspaceOps.getCloneOfWorkspace.assert_not_called()
    harness.liteConversion._convert.assert_called_once_with(
        names.plain(RUN_NUMBER, False), names.plain(RUN_NUMBER, True), export=True
    )
    assert harness.tags == {
        names.plain(RUN_NUMBER, False): "nexusFile",
        names.plain(RUN_NUMBER, True): "nexusFile>liteConversion",
    }


@pytest.mark.parametrize("harness", [{"sources": standardSources(fileAvailable=False)}], indirect=True)
def test_lite_conversion_of_live_data(harness):
    data = harness.liteResolver.resolve(item(True))
    assert data.provenance == [K.LIVE, K.LITE_CONVERSION]
    harness.liteConversion._convert.assert_called_once_with(
        names.plain(RUN_NUMBER, False), names.plain(RUN_NUMBER, True), export=False
    )
    # The native live data is recorded as uncacheable, by the conversion's own native resolver;
    #   the lite-mode data converted from it is uncacheable as well.
    assert harness.cache.uncacheableKeys == [(RUN_NUMBER, False), (RUN_NUMBER, True)]


def test_lite_conversion_uses_cached_native_data(harness):
    raw = names.raw(RUN_NUMBER, False)
    harness.ads[raw] = None
    harness.tags[raw] = "nexusFile"
    data = harness.liteResolver.resolve(item(True))
    assert data.loader == "cached"
    assert data.provenance == [K.NEXUS_FILE, K.LITE_CONVERSION]
    assert harness.sources[K.NEXUS_FILE].loads == []


@pytest.mark.parametrize(
    "harness", [{"sources": standardSources(fileAvailable=False, liveAvailable=False)}], indirect=True
)
def test_lite_conversion_without_native_data(harness):
    with pytest.raises(RuntimeError, match=r"is not present on disk, and no live-data connection is available"):
        harness.liteResolver.resolve(item(True))


@pytest.mark.parametrize("harness", [{"sources": standardSources(liteFileAvailable=True)}], indirect=True)
def test_lite_file_before_conversion(harness):
    assert harness.liteResolver.resolve(item(True)).provenance == [K.LITE_FILE]
    assert harness.sources[K.NEXUS_FILE].loads == []


@pytest.mark.parametrize("harness", [{"sources": standardSources(fileAvailable=False)}], indirect=True)
def test_uncacheable_source_is_recorded(harness):
    harness.resolver.resolve(item())
    assert harness.cache.uncacheableKeys == [(RUN_NUMBER, False)]
    assert harness.cache.loadedRuns == {(RUN_NUMBER, False): 0}


def test_cache_hit_copies_the_raw_workspace(harness):
    raw = names.raw(RUN_NUMBER, False)
    harness.ads[raw] = None
    harness.tags[raw] = "nexusFile"
    data = harness.resolver.resolve(item())
    assert data.loader == "cached"
    assert data.provenance == [K.NEXUS_FILE]
    harness.workspaceOps.getCloneOfWorkspace.assert_called_once_with(raw, names.plain(RUN_NUMBER, False))
    assert harness.sources[K.NEXUS_FILE].loads == []


def test_cache_hit_without_provenance(harness):
    harness.ads[names.raw(RUN_NUMBER, False)] = None
    assert harness.resolver.resolve(item()).provenance == []


def test_fetchSingleUse(harness):
    result = harness.resolver.fetchSingleUse(item())
    assert result == {
        "result": True,
        "loader": "load:nexusFile",
        "workspace": names.plain(RUN_NUMBER, False),
        "dataSource": "nexusFile",
    }
    assert harness.cache.loadedRuns == {}


def test_fetchCached(harness):
    first = harness.resolver.fetchCached(item())
    assert first["workspace"] == names.copy(RUN_NUMBER, False, 1)
    assert first["dataSource"] == "nexusFile"
    assert names.raw(RUN_NUMBER, False) in harness.ads
    assert names.plain(RUN_NUMBER, False) not in harness.ads
    assert harness.cache.loadedRuns == {(RUN_NUMBER, False): 1}

    second = harness.resolver.fetchCached(item())
    assert second["loader"] == "cached"
    assert second["workspace"] == names.copy(RUN_NUMBER, False, 2)
    assert second["dataSource"] == "nexusFile"
    assert harness.cache.loadedRuns == {(RUN_NUMBER, False): 2}


def test_fetchCached_caches_the_converted_input(harness):
    result = harness.liteResolver.fetchCached(item(True))
    assert result["workspace"] == names.copy(RUN_NUMBER, True, 1)
    assert harness.cache.loadedRuns == {(RUN_NUMBER, True): 1, (RUN_NUMBER, False): 0}
    assert names.raw(RUN_NUMBER, False) in harness.ads
    assert names.raw(RUN_NUMBER, True) in harness.ads


@pytest.mark.parametrize("harness", [{"sources": standardSources(fileAvailable=False)}], indirect=True)
def test_fetchCached_uncacheable_is_not_reused(harness):
    first = harness.resolver.fetchCached(item())
    assert first["workspace"] == names.copy(RUN_NUMBER, False, 1)
    # not renamed to the raw workspace
    assert names.raw(RUN_NUMBER, False) not in harness.ads
    second = harness.resolver.fetchCached(item())
    assert second["loader"] == "load:live"
    assert second["workspace"] == names.copy(RUN_NUMBER, False, 1)
    assert len(harness.sources[K.LIVE].loads) == 2


@pytest.mark.parametrize(
    "harness",
    [{"sources": standardSources(registered=True), "native": ("nexusFile", "live", "registered")}],
    indirect=True,
)
def test_exclusive_source_is_used_whatever_the_order(harness):
    data = harness.resolver.resolve(item())
    assert data.provenance == [K.REGISTERED]
    assert harness.sources[K.NEXUS_FILE].loads == []


@pytest.mark.parametrize(
    "harness", [{"sources": standardSources(registered=True, liteFileAvailable=True)}], indirect=True
)
def test_exclusive_native_source_excludes_the_lite_file(harness):
    assert harness.liteConversion.exclusiveFor(item(True))
    data = harness.liteResolver.resolve(item(True))
    assert data.provenance == [K.REGISTERED, K.LITE_CONVERSION]
    assert harness.sources[K.LITE_FILE].loads == []
    harness.liteConversion._convert.assert_called_once_with(
        names.plain(RUN_NUMBER, False), names.plain(RUN_NUMBER, True), export=False
    )


@pytest.mark.parametrize(
    "harness", [{"sources": standardSources(registered=True), "native": ("nexusFile", "live")}], indirect=True
)
def test_exclusive_source_not_configured_is_an_error(harness):
    # The run's registered workspace must not be silently replaced by its file.
    with pytest.raises(
        RuntimeError,
        match=r"configuration error: the 'registered' source of native neutron data is required for run '12345', "
        r"but 'dataSources.neutron.native' does not list it",
    ):
        harness.resolver.resolve(item())
    assert not harness.liteConversion.exclusiveFor(item(True))


def test_no_exclusive_source(harness):
    assert not harness.liteConversion.exclusiveFor(item(True))
