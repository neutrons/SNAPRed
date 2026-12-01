from unittest import mock

import pytest

from snapred.backend.dao.ingredients.GroceryListItem import GroceryListItem
from snapred.backend.data.GroceryService import GroceryService
from snapred.backend.data.source.DataCache import ResidentDataCache, SingleEntryDataCache
from snapred.backend.data.source.DataProducts import DataProducts
from snapred.backend.data.source.DataSourceKind import DataSourceKind
from snapred.backend.data.source.GroupingSources import GroupingDataCache
from snapred.backend.data.source.Product import Product
from snapred.backend.data.source.Resolution import Resolution

K = DataSourceKind


class FakeSource:
    def __init__(self, kind: DataSourceKind, product: Product, resolution: Resolution):
        self.kind = kind
        self.product = product
        self.provides = resolution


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
    assert type(mask.cache) is ResidentDataCache


def test_groceryService_monitor_is_native_only():
    service = GroceryService(dataService=mock.Mock())
    monitor = service.dataProducts.resolver(Product.MONITOR, Resolution.NATIVE)
    assert set(monitor.sources.sources) == {K.NEXUS_FILE}
    assert type(monitor.cache) is ResidentDataCache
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
