import pytest
from util.Config_helpers import Config_override

from snapred.backend.dao.ingredients.GroceryListItem import GroceryListItem
from snapred.backend.data.source.DataSource import DataSource
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.DataSourceRegistry import DataSourceRegistry
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution

K = DataSourceKind


class FakeSource(DataSource):
    def __init__(self, kind, provides, available=True, exclusive=False):
        super().__init__(provides=provides, product=Product.NEUTRON)
        self._kind = kind
        self._available = available
        self._exclusive = exclusive

    @property
    def kind(self):
        return self._kind

    def available(self, item):  # noqa: ARG002
        return self._available

    def exclusiveFor(self, item):  # noqa: ARG002
        return self._exclusive

    def load(self, item, outputWorkspace):  # noqa: ARG002
        return self._sourced(outputWorkspace, "fake")


def nativeSources():
    return [
        FakeSource(K.REGISTERED, Resolution.NATIVE),
        FakeSource(K.NEXUS_FILE, Resolution.NATIVE),
        FakeSource(K.LIVE, Resolution.NATIVE),
    ]


def test_sources_are_keyed_by_kind():
    sources = nativeSources()
    registry = DataSourceRegistry(Resolution.NATIVE, sources, Product.NEUTRON)
    assert registry.resolution == Resolution.NATIVE
    assert registry.sources == {K.REGISTERED: sources[0], K.NEXUS_FILE: sources[1], K.LIVE: sources[2]}


def test_source_of_another_resolution_is_rejected():
    with pytest.raises(
        RuntimeError, match=r"the 'liteFile' source provides lite neutron data, not native neutron data"
    ):
        DataSourceRegistry(
            Resolution.NATIVE, [*nativeSources(), FakeSource(K.LITE_FILE, Resolution.LITE)], Product.NEUTRON
        )


@pytest.mark.parametrize("order", [["nexusFile", "live"], ["live", "nexusFile"], ["live"]])
def test_ordered_follows_the_configuration(order):
    registry = DataSourceRegistry(Resolution.NATIVE, nativeSources(), Product.NEUTRON)
    with Config_override("dataSources.neutron.native", order):
        assert [source.kind for source in registry.ordered()] == [K(kind) for kind in order]


def test_ordered_rejects_a_source_not_in_the_registry():
    registry = DataSourceRegistry(Resolution.NATIVE, nativeSources(), Product.NEUTRON)
    with Config_override("dataSources.neutron.native", ["nexusFile", "liteFile"]):
        with pytest.raises(RuntimeError, match=r"lists 'liteFile', which is not a source of native neutron data"):
            registry.ordered()


def test_configured_order():
    # The order in `application.yml`.
    assert [
        source.kind for source in DataSourceRegistry(Resolution.NATIVE, nativeSources(), Product.NEUTRON).ordered()
    ] == [
        K.REGISTERED,
        K.NEXUS_FILE,
        K.LIVE,
    ]


def test_source_of_another_product_is_rejected():
    source = FakeSource(K.NEXUS_FILE, Resolution.NATIVE)
    source.product = Product.NORMALIZATION
    with pytest.raises(RuntimeError, match=r"provides native normalization data, not native neutron data"):
        DataSourceRegistry(Resolution.NATIVE, [source], Product.NEUTRON)


def test_order_is_configured_per_product():
    source = FakeSource(K.NORMALIZATION_VERSION, Resolution.LITE)
    source.product = Product.NORMALIZATION
    registry = DataSourceRegistry(Resolution.LITE, [source], Product.NORMALIZATION)
    assert registry.product == Product.NORMALIZATION
    assert registry.ordered() == [source]


ITEM = GroceryListItem(workspaceType="neutron", runNumber="12345", useLiteMode=False)


def test_select_the_first_available_source():
    registered, file, live = (
        FakeSource(K.REGISTERED, Resolution.NATIVE, available=False),
        FakeSource(K.NEXUS_FILE, Resolution.NATIVE),
        FakeSource(K.LIVE, Resolution.NATIVE),
    )
    registry = DataSourceRegistry(Resolution.NATIVE, [registered, file, live], Product.NEUTRON)
    assert registry.select(ITEM) is file
    with Config_override("dataSources.neutron.native", ["live", "nexusFile"]):
        assert registry.select(ITEM) is live


def test_select_an_exclusive_source():
    registered, file = (
        FakeSource(K.REGISTERED, Resolution.NATIVE, exclusive=True),
        FakeSource(K.NEXUS_FILE, Resolution.NATIVE),
    )
    registry = DataSourceRegistry(Resolution.NATIVE, [registered, file], Product.NEUTRON)
    with Config_override("dataSources.neutron.native", ["nexusFile", "registered"]):
        assert registry.select(ITEM) is registered


def test_select_an_exclusive_source_that_is_not_configured():
    registered, file = (
        FakeSource(K.REGISTERED, Resolution.NATIVE, exclusive=True),
        FakeSource(K.NEXUS_FILE, Resolution.NATIVE),
    )
    registry = DataSourceRegistry(Resolution.NATIVE, [registered, file], Product.NEUTRON)
    with Config_override("dataSources.neutron.native", ["nexusFile"]):
        with pytest.raises(
            RuntimeError, match=r"'registered' source of native neutron data is required for run '12345'"
        ):
            registry.select(ITEM)


def test_select_none_available():
    registry = DataSourceRegistry(
        Resolution.NATIVE, [FakeSource(K.NEXUS_FILE, Resolution.NATIVE, available=False)], Product.NEUTRON
    )
    with Config_override("dataSources.neutron.native", ["nexusFile"]):
        assert registry.select(ITEM) is None
