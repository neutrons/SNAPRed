from unittest import mock

import pytest

from snapred.backend.dao.ingredients.GroceryListItem import GroceryListItem
from snapred.backend.data.GroceryService import GroceryService
from snapred.backend.data.source.DataCache import (
    ResidentDataCache,
    ResidentOnlyDataCache,
    SingleEntryDataCache,
    UncachedDataCache,
)
from snapred.backend.data.source.DataProducts import DataProducts
from snapred.backend.data.source.DataSource import DataSource
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.GroupingSources import GroupingDataCache
from snapred.backend.data.source.NamedDataSource import NamedDataSource
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution

K = DataSourceKind


class FakeSource(NamedDataSource):
    def __init__(self, kind: DataSourceKind, product: Product, resolution: Resolution):
        super().__init__(provides=resolution, product=product)
        self._kind = kind

    @property
    def kind(self):
        return self._kind

    def available(self, item):  # noqa: ARG002
        return True

    def locate(self, item):  # noqa: ARG002
        return None

    def loadFrom(self, item, location):  # noqa: ARG002
        raise NotImplementedError


class UnnamedSource(DataSource):
    @property
    def kind(self):
        return K.NEXUS_FILE

    def available(self, item):  # noqa: ARG002
        return True

    def load(self, item, outputWorkspace):  # noqa: ARG002
        raise NotImplementedError


def item(useLiteMode: bool) -> GroceryListItem:
    return GroceryListItem(
        workspaceType="normalization", runNumber="1", useLiteMode=useLiteMode, state="s", normCalVersion=1
    )


def products() -> DataProducts:
    p = DataProducts(mock.Mock())
    for resolution in Resolution:
        p.add(
            Product.NORMALIZATION,
            resolution,
            [FakeSource(K.NORMALIZATION_VERSION, Product.NORMALIZATION, resolution)],
            mock.sentinel.cache,
        )
    return p


@pytest.mark.parametrize("resolution", list(Resolution))
def test_add(resolution):
    p = products()
    registry = p.registry(Product.NORMALIZATION, resolution)
    assert (registry.product, registry.resolution) == (Product.NORMALIZATION, resolution)
    assert set(registry.sources) == {K.NORMALIZATION_VERSION}
    resolver = p.resolver(Product.NORMALIZATION, resolution)
    assert resolver.sources is registry
    assert resolver.cache is mock.sentinel.cache


def test_add_twice():
    p = products()
    with pytest.raises(RuntimeError, match=r"already added"):
        p.add(
            Product.NORMALIZATION,
            Resolution.NATIVE,
            [FakeSource(K.NORMALIZATION_VERSION, Product.NORMALIZATION, Resolution.NATIVE)],
            mock.sentinel.cache,
        )


def test_no_sources_at_a_resolution():
    p = DataProducts(mock.Mock())
    p.add(
        Product.NORMALIZATION,
        Resolution.NATIVE,
        [FakeSource(K.NORMALIZATION_VERSION, Product.NORMALIZATION, Resolution.NATIVE)],
        mock.sentinel.cache,
    )
    with pytest.raises(RuntimeError, match=r"has no sources at lite resolution"):
        p.resolve(Product.NORMALIZATION, item(True))
    with pytest.raises(RuntimeError, match=r"has no sources at native resolution"):
        p.registry(Product.DIFFCAL_TABLE, Resolution.NATIVE)


def test_neutron_data_is_not_a_product():
    with pytest.raises(RuntimeError, match=r"'neutron' data has its own resolver"):
        DataProducts(mock.Mock()).add(
            Product.NEUTRON, Resolution.NATIVE, [FakeSource(K.NEXUS_FILE, Product.NEUTRON, Resolution.NATIVE)], None
        )


def test_a_source_must_name_its_workspace():
    with pytest.raises(RuntimeError, match=r"the 'nexusFile' source does not name its workspace"):
        DataProducts(mock.Mock()).add(
            Product.NORMALIZATION,
            Resolution.NATIVE,
            [UnnamedSource(provides=Resolution.NATIVE, product=Product.NORMALIZATION)],
            None,
        )


def test_resolveRequired():
    p = products()
    resolver = p.resolver(Product.NORMALIZATION, Resolution.LITE)
    with mock.patch.object(resolver, "resolve", return_value=mock.sentinel.data):
        assert p.resolveRequired(Product.NORMALIZATION, item(True)) is mock.sentinel.data
    with mock.patch.object(resolver, "resolve", return_value=None):
        with pytest.raises(RuntimeError, match=r"There is no lite normalization data for run '1'"):
            p.resolveRequired(Product.NORMALIZATION, item(True))


def test_caches_are_listed_once():
    p = DataProducts(mock.Mock())
    shared, single = mock.Mock(), mock.Mock()
    shared.cachedWorkspaces.return_value = ["table", "mask"]
    single.cachedWorkspaces.return_value = ["normalization"]
    for resolution in Resolution:
        for product in (Product.DIFFCAL_TABLE, Product.DIFFCAL_MASK):
            p.add(product, resolution, [FakeSource(K.CALIBRATION_VERSION, product, resolution)], shared)
        p.add(
            Product.NORMALIZATION,
            resolution,
            [FakeSource(K.NORMALIZATION_VERSION, Product.NORMALIZATION, resolution)],
            single,
        )
    assert p.cachedWorkspaces() == ["table", "mask", "normalization"]
    p.rebuildCaches()
    shared.rebuild.assert_called_once_with()
    single.rebuild.assert_called_once_with()


@pytest.mark.parametrize("useLiteMode", [False, True])
def test_resolve_uses_the_resolver_of_the_item_resolution(useLiteMode):
    p = products()
    resolver = p.resolver(Product.NORMALIZATION, Resolution.fromLiteMode(useLiteMode))
    with mock.patch.object(resolver, "resolve", return_value=mock.sentinel.data) as resolve:
        assert p.resolve(Product.NORMALIZATION, item(useLiteMode)) is mock.sentinel.data
    resolve.assert_called_once_with(item(useLiteMode))


@pytest.mark.parametrize("resolution", list(Resolution))
def test_groceryService_products(resolution):
    # `GroceryService` decides the sources and the cache of each product.
    service = GroceryService(dataService=mock.Mock())
    for product in (Product.DIFFCAL_TABLE, Product.DIFFCAL_MASK):
        assert set(service.dataProducts.registry(product, resolution).sources) == {
            K.CALIBRATION_FILE,
            K.CALIBRATION_VERSION,
        }
        cache = service.dataProducts.resolver(product, resolution).cache
        assert type(cache) is ResidentDataCache
    assert set(service.dataProducts.registry(Product.NORMALIZATION, resolution).sources) == {K.NORMALIZATION_VERSION}
    assert service.dataProducts.resolver(Product.NORMALIZATION, resolution).cache is service.normalizationCache
    assert isinstance(service.normalizationCache, SingleEntryDataCache)


@pytest.mark.parametrize("resolution", list(Resolution))
def test_groceryService_reduction_products(resolution):
    service = GroceryService(dataService=mock.Mock())
    grouping = service.dataProducts.resolver(Product.GROUPING, resolution)
    assert set(grouping.sources.sources) == {K.GROUPING_FILE}
    # One grouping cache, shared by the resolutions.
    assert isinstance(service.groupingCache, GroupingDataCache)
    assert grouping.cache is service.groupingCache
    mask = service.dataProducts.resolver(Product.REDUCTION_PIXEL_MASK, resolution)
    assert set(mask.sources.sources) == {K.REDUCTION_OUTPUT}
    assert type(mask.cache) is ResidentOnlyDataCache


def test_groceryService_monitor_is_native_only():
    service = GroceryService(dataService=mock.Mock())
    monitor = service.dataProducts.resolver(Product.MONITOR, Resolution.NATIVE)
    assert set(monitor.sources.sources) == {K.NEXUS_FILE}
    assert type(monitor.cache) is UncachedDataCache
    with pytest.raises(RuntimeError, match=r"has no sources at lite resolution"):
        service.dataProducts.resolver(Product.MONITOR, Resolution.LITE)


@pytest.mark.parametrize("useLiteMode", [False, True])
def test_groceryService_fetchMonitorWorkspace_is_native(useLiteMode):
    service = GroceryService(dataService=mock.Mock())
    lite = item(useLiteMode)
    with mock.patch.object(
        service.dataProducts, "resolve", return_value=mock.Mock(workspace=mock.sentinel.ws)
    ) as resolve:
        assert service.fetchMonitorWorkspace(lite) is mock.sentinel.ws
    product, nativeItem = resolve.call_args.args
    assert product == Product.MONITOR
    assert not nativeItem.useLiteMode
    assert nativeItem.runNumber == lite.runNumber
