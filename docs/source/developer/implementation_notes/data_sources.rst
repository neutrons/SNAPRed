Data sources, and registered neutron data (live reduction under ``livereduce``)
-------------------------------------------------------------------------------

**Status: implemented.**

This design has three parts:

1. **Neutron data sources** (PR 1): a refactoring of the neutron-data fetch in ``GroceryService`` into
   a single system of *data sources*.  This changes no behavior, except that every fetched workspace is
   now tagged with its provenance.  The framework is designed for all of the kinds of data that
   ``GroceryService`` loads, not only neutron data.
2. **Registered neutron data** (PR 2): a new data source, for a workspace that is registered with
   SNAPRed by an external process, such as ``livereduce``.  With part 1 in place, this is one more
   source, plus its registration.
3. **Other data** (PRs 3 and 4): diffraction-calibration tables and masks, and normalization (PR 3);
   then grouping, reduction pixel masks and monitor data (PR 4), are moved onto the same framework.

Motivation
==========

Neutron data sources
~~~~~~~~~~~~~~~~~~~~

The neutron data for a run can now come from:

* the native NeXus file on disk;
* the lite-mode file on disk;
* SNAPRed's own live-data listener;
* conversion of native data to lite mode, in this process.  The converted data is then (optionally)
  exported to disk, where it becomes the lite-mode file for later fetches.

The choice between these is spread over the nested ``_fetchNeutronDataLite`` -> ``_fetchNeutronDataNative``
-> ``_fetchNeutronDataSingleUse`` calls, a ``missingDataHandler`` callback, and an ad-hoc
``fromLiveData`` flag, which decides whether converted data is exported.  The ``_loadedRuns`` cache is
interleaved with all of these.  Nothing records which of the sources a workspace actually came from.
Adding a further source to this structure would make it harder to follow, and ``GroceryService`` is
already very large.

Registered neutron data
~~~~~~~~~~~~~~~~~~~~~~~

There is a need to run reduction -- with all of the additions that SNAPWrap makes to it -- from within
Mantid's live-reduction framework, `livereduce <https://github.com/mantidproject/livereduce>`_.

``livereduce`` is a headless daemon, run by ``systemd`` as ``snsdata`` on the beamline.  It calls
``StartLiveData`` itself (``AccumulationMethod="Add"``, ``FromStartOfRun=True``,
``UpdateEvery`` from its configuration, 30 s by default), and runs two instrument-provided scripts from
``/SNS/SNAP/shared/livereduce``:

* ``reduce_SNAP_live_proc.py``: run on each incoming chunk (``input``), writing ``output``, which is
  added to an accumulation workspace;
* ``reduce_SNAP_live_post_proc.py``: run on each update, with the *accumulated* workspace as ``input``.

The accumulated data is therefore created and owned by ``livereduce``, not by SNAPRed.  How that data
is produced (the processing script) is outside the scope of SNAPRed.

Decisions
=========

1. **One system describes where data comes from.**  Each source is an object that declares the kind
   of data (its product) and the resolution (native or lite) that it provides.  The sources of each
   product, at each resolution, are held in a registry of their own.  A source that derives its data from other data obtains that data
   itself, from the registry that provides it.  The order in which sources are tried is configuration,
   not code.

2. **Each source provides exactly one product.**  Where two products come from the same file (a
   diffraction-calibration table and its mask), there are two sources, which share an implementation.
   A source may read both from the file at once, and return the other as ``alsoLoaded``.

3. **Every fetched workspace records its provenance**: the chain of sources that produced it.

4. **Reduction is not aware of registered data.**  ``ReductionRequest`` and ``GroceryListItem`` are
   *not* extended with an input-workspace field.  The concern is not that a workspace comes from
   outside SNAPRed, but that it would be *unmanaged*: any request could name any workspace, as a
   second way of initializing run data, with no record of where that data came from and no SNAPRed
   control of its lifecycle.  It would also bloat the request.

5. **An external workspace is formally *registered* with SNAPRed as the data source for a run
   number.**  Registration goes through an API endpoint (a ``SNAPRequest``), so that it passes
   through the interface layer like any other request.  A reduction of that run number then proceeds
   exactly as it does now; only the source of the neutron data differs.

   By registering a workspace, the caller hands it over to SNAPRed as the data for that run -- in
   spirit.  This is a compromise: SNAPRed cannot guarantee that the caller does not go on to modify or
   delete the workspace (``livereduce`` itself adds to it on every update).  SNAPRed limits the effect
   of this: it validates the registration on each fetch, works only on a clone, never caches the data,
   and records the origin of the data in its provenance.

6. **Output is not saved on each update.**  Whether, and when, to save is a decision for the caller
   (SNAPWrap or the post-processing script), and does not involve SNAPRed.

Design: neutron data sources
============================

The sources, the registries, the resolvers and the registration owner go into a new package,
``snapred.backend.data.source``.  ``GroceryService`` keeps its public fetch methods
(``fetchNeutronDataSingleUse``, ``fetchNeutronDataCached``, ``clearLiveDataCache``, ...), and delegates to
``NeutronDataSources``.

Sources
~~~~~~~

.. code-block:: python

    class DataSource(ABC):
        kind: DataSourceKind      # nexusFile, liteFile, live, registered, liteConversion, ...
        provides: Resolution      # native or lite
        product: Product          # neutron, diffcalTable, diffcalMask, normalization,
                                  #   grouping, reductionPixelMask, monitor
        cacheable: bool = True

        def available(self, item: GroceryListItem) -> bool: ...
        def exclusiveFor(self, item: GroceryListItem) -> bool: ...   # False, unless the source overrides it
        def load(self, item: GroceryListItem, outputWorkspace: WorkspaceName) -> SourcedData: ...

    class DataSourceRegistry:
        product: Product
        resolution: Resolution    # every source in the registry provides this product, at this resolution
        def ordered(self) -> list[DataSource]: ...   # in the order set by `dataSources.<product>.<resolution>`
        def select(self, item: GroceryListItem) -> DataSource | None: ...   # see "Resolver"

``SourcedData`` holds the workspace name, the loader that was used, its resolution, the provenance chain,
for derived data, the data that it was derived from (``derivedFrom``), and any other workspaces that the
source loaded with it, from the same file (``alsoLoaded``).

``NeutronDataSources`` builds the two registries, a resolver for each, and the shared cache.
``GroceryService`` holds that object (``neutronData``), and delegates its neutron-data fetches to it.
(It also holds ``dataProducts`` and ``instrumentDonors``: see *Design: other data*.)  The registries are:

=========================  ===========  ==========  =========
native registry            provides     cacheable   exclusive
=========================  ===========  ==========  =========
``FileSource`` (native)    native       yes
``LiveListenerSource``     native       no [#]_
``RegisteredSource``       native       **no**      **yes**
=========================  ===========  ==========  =========

=========================  ===========  ==========  ==========================================
lite registry              provides     cacheable   exclusive
=========================  ===========  ==========  ==========================================
``FileSource`` (lite)      lite         yes
``LiteConversionSource``   lite         yes         when a native source is exclusive
=========================  ===========  ==========  ==========================================

.. [#] As now: live data has a cache entry, which ``clearLiveDataCache`` removes, but no raw workspace,
   so it is never reused.

* ``FileSource`` is one implementation for both resolutions: its kind is ``nexusFile`` or ``liteFile``.
  It is not available when the item requests live data
  (``item.liveDataArgs`` is set), as now.
* ``LiveListenerSource`` keeps all of its existing behavior: the run-status checks, the run-number
  checks, the ``LiveDataState`` exceptions, and the different errors for an explicit live-data request
  and for the live-data fallback.
* ``LiteConversionSource`` depends on the native sources, so it is not their neighbor: it is given the
  *native registry*, and obtains its native data through a ``NeutronDataResolver`` of its own, built
  from that registry and the shared cache.  It clones the native data and converts the clone to lite
  mode.  It exports the converted data to disk **only when the native data came from** ``nexusFile`` (or has no recorded provenance:
  a cached workspace that was not loaded through a data source).  This replaces the
  ``fromLiveData`` flag, and means that neither live nor registered data is ever exported: a lite-mode
  file of a partially-acquired run would otherwise be loaded later, by every file-based reduction of
  that run, as though it were the complete data.

Resolver
~~~~~~~~

A ``NeutronDataResolver`` produces the data for an item from one registry, so at one resolution.
``NeutronDataSources`` has a resolver for each registry, and chooses one by the item's ``useLiteMode``.

The registry selects the source (``DataSourceRegistry.select``), for this resolver and for the generic
``DataResolver`` alike:

1. If an *exclusive* source is available for the item, it is the only source that may be used.  An
   exclusive source that the configuration does not list is a configuration error: the item requires it,
   and no other source may stand in for it (for example, a registered run's data never silently comes from
   its file).  For a
   lite-mode request, an exclusive native source must also exclude the lite-mode file: the lite
   registry treats ``LiteConversionSource`` as exclusive when its native registry has an exclusive
   source available for the item, so that the registered data is converted.
2. Otherwise, the sources in the registry are tried in the configured order.  The first available
   source is used.
3. If no source is available, the resolver raises an error.

The resolvers do not resolve one resolution from another: a deriving source (``LiteConversionSource``)
does that itself, through its own resolver.

The order is set in ``application.yml``:

.. code-block:: yaml

    dataSources:
      neutron:
        native: [registered, nexusFile, live]
        lite: [liteFile, liteConversion]
      diffcalTable:
        native: [calibrationFile, calibrationVersion]
        lite: [calibrationFile, calibrationVersion]
      ...

Cache
~~~~~

The ``_loadedRuns`` cache moves out of ``GroceryService`` into its own object, ``NeutronDataCache``.  It
keeps its current behavior: a raw workspace per run number and resolution, and numbered copies for each
cached fetch, including the native data of a lite-mode conversion (its ``derivedFrom``), which is
cached at its own resolution.  Each resolver checks the cache before any source; the cache is shared, so
the conversion's native resolver uses cached native data.  Data
from a source that is not cacheable is given a cache entry without a raw workspace, so that it is never
reused.  A cache hit does not add to the provenance: a copy of a cached workspace has the provenance of
the original.

Provenance metadata
~~~~~~~~~~~~~~~~~~~

Add a ``dataSource`` field to ``WorkspaceMetadata`` (``snapred.backend.dao.WorkspaceMetadata``).  Its value
is the provenance chain, from the original source to the final one, for example:

* ``nexusFile``
* ``liteFile``
* ``nexusFile>liteConversion``
* ``live>liteConversion``
* ``registered>liteConversion``

The value is ``unset`` for workspaces created before this field existed.  The resolver writes it on
*every* neutron-data fetch -- otherwise a missing tag would be ambiguous.  As workspace metadata is held
in the logs, it propagates through cloning to the reduction output.  ``ReductionService`` already reads
this metadata, so ``dataSource`` could later be carried into the ``ReductionRecord`` as well.

A single chain value is used, rather than separate fields for the original and the final source, so
that it remains correct if more transforming sources are added.

Design: other data
==================

The same framework applies to the other kinds of data that ``GroceryService`` loads.  Each of these was
(and the grouping, the reduction pixel mask and the monitor still are) a separate method, with its own
check for a resident workspace, its own load, and its own cache.  This is
done in two steps: first the calibration and normalization data, then the grouping, the reduction pixel
mask and the monitor.

Calibration and normalization
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``DataProducts`` holds the resolver (and so the registry) of each product, at each resolution that it has.  It
is generic: it does not group the products by the workflow that uses them, and it does not decide which
products there are.  ``GroceryService`` adds each product, with its sources and its cache
(``_addDataProducts``), and holds the caches that it uses directly, such as ``normalizationCache``.  Any
rule that is particular to one product stays in that product's fetch method.

=====================  =========================================  =================================
product                sources                                    cache
=====================  =========================================  =================================
diffCal table          ``calibrationFile`` (exclusive),            resident in the ADS, by name
                       ``calibrationVersion``
diffCal mask           ``calibrationFile`` (exclusive),            resident in the ADS, by name
                       ``calibrationVersion``
normalization          ``normalizationVersion``                    one entry: the last one loaded
=====================  =========================================  =================================

* **Source kinds name where the file is:** ``calibrationVersion`` and ``normalizationVersion`` load the
  file in the directory of a calibration or normalization version.  The version's record is read only
  for the names of its workspaces: a record is not a product, and no source loads one.
* **Named sources:** where the name of the workspace depends on where the data comes from (the calibration
  record, or the file that ``item.diffCalFilePath`` names), the source names it.  So the generic
  ``DataResolver`` chooses the source first, asks it to *locate* the data (a ``DataLocation``: the name,
  and whatever the source looked up to find it), and then checks the cache: the reverse of the
  neutron-data resolver, whose names do not depend on the source.  The source then loads from that
  location, so that a record is read once per fetch.  A source may have no such data for an item (a
  calibration record without a mask): the result is then ``None``.  The fetch of a product that is
  required (the table, the normalization) raises an error instead (``DataProducts.resolveRequired``).
* **The table and the mask are read together:** they are separate products, with separate sources, which
  share an implementation.  The mask is generally needed whenever the table is, so the load of either one
  runs ``LoadCalibrationWorkspaces`` once, for both (except one that is already in the ADS), and returns the
  other as ``alsoLoaded``: it is tagged and cached with the same provenance.  So applying a diffraction
  calibration in ``_processNeutronDataCopy`` also loads the mask, and a later mask fetch reuses it.  The
  table is validated whenever it is loaded, including when it is loaded with the mask.
* **A failed load is not reused:** a load that fails (for example, a table that fails validation) leaves
  nothing in the ADS under the names it was loading, and a normalization whose processing fails is removed.
  Otherwise, the next fetch would find the workspace resident, and reuse it as cached data.
* **Caches:** the data-product caches are caches like the others.  ``GroceryService.getCachedWorkspaces``
  includes the workspaces that they loaded, so ``clearADS`` keeps them unless it is asked to clear the
  cache, and ``rebuildCache`` makes them consistent with the ADS.
* **Native and lite share an implementation:** the native and lite sources of each product are one
  implementation, parameterized by resolution, which only selects which file the lookup finds.
* **Instrument donor:** the calibration sources need an instrument donor.  The donor cache moves out of
  ``GroceryService`` into ``InstrumentDonors``, which the sources use directly.
* **Processing step:** a normalization that is loaded (not reused) is then processed as neutron data, by
  ``GroceryService`` (``_processNeutronDataCopy``): the processing is not part of the source.
* **Provenance:** the mask and the normalization are tagged with ``dataSource``.  A table workspace has no
  logs, so its provenance is only returned, and is unknown when the table is reused.  The existing
  ``diffcalState`` and ``normalizationState`` tags are unchanged: they record what was *applied* to a
  sample workspace, not where a workspace came from.
* **Boundary:** a source decides how a product is brought into the ADS.  *Which* file and version contain
  it is still decided by ``LocalDataService`` (including, on ``exp``, the read-only calibration failover),
  below the source layer.  The sources use only its interface -- ``readCalibrationRecord``,
  ``readNormalizationRecord``, ``calibrationDataPath`` and ``normalizationDataPath`` -- and never an
  indexer, so a change to how a version is found is made in one place.
* ``fetchDefaultDiffCalTable`` is not a source: it generates a default table under its own name, and is
  never a fallback for an indexed table.

Grouping, reduction pixel mask and monitor
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``GroceryService`` adds three more products to ``DataProducts``, and holds the ``groupingCache``.  All
three have named sources, resolved by the generic ``DataResolver``.

=====================  ===========================  ==========  ===========================================
product                sources                      resolution  cache
=====================  ===========================  ==========  ===========================================
grouping               ``groupingFile``             both        by grouping scheme, state and resolution
                                                                (``GroupingDataCache``)
reduction pixel mask   ``reductionOutput``          both        resident in the ADS, by name; not one of
                                                                the cached workspaces
                                                                (``ResidentOnlyDataCache``)
monitor                ``nexusFile``                native      none: loaded at each fetch
                                                                (``UncachedDataCache``)
=====================  ===========================  ==========  ===========================================

.. code-block:: yaml

    dataSources:
      ...
      grouping:
        native: [groupingFile]
        lite: [groupingFile]
      reductionPixelMask:
        native: [reductionOutput]
        lite: [reductionOutput]
      monitor:
        native: [nexusFile]

* **The cache decides the name:** a grouping workspace is reused for every run of the same state, under the
  name that it was first loaded with, which names the run it was loaded for.  So the cache cannot be
  checked by the name that the source gives.  The cache interface is
  ``lookup(item, location) -> (name, cached)``, ``beforeLoad(item, location)`` and
  ``record(item, location, name)``: ``DataResolver`` passes the location that the source found, and loads
  under the name that the cache returns, if the data is not cached.

  * ``ResidentDataCache``, ``ResidentOnlyDataCache`` and ``SingleEntryDataCache`` use only
    ``location.workspace``, and whether it is resident.
  * ``GroupingDataCache`` is keyed by grouping scheme, state and resolution.  It takes the state from the
    ``GroupingLocation`` that ``GroupingFileSource.locate`` returns, and does not read the state itself.  A
    grouping is reused only for the state it was loaded for: the state of ``LIVE`` can change from one update
    to the next.
    ``DataResolver`` passes that one location to ``lookup``, ``beforeLoad`` and ``record``, so a grouping is
    looked up and recorded under the same key.

    The state is still read again during a load, by ``LocalDataService.groupingDefinitionPath`` and by the
    instrument donor.  Those reads agree with the one in ``locate``: for a run, the state is cached, and for
    registered neutron data, such as ``LIVE``, it is read from the logs of the registered workspace, which
    do not change during an update.
* **Only a grouping that was loaded for the key is reused.**  A grouping's name does not include its state,
  so a resident workspace of that name may have been loaded for another state: for example, for live data,
  before the detector moved.  So ``GroupingDataCache`` does not adopt a resident workspace that it did not
  record for the key: it deletes it, and the grouping is loaded under that name (a loader does not replace a
  resident workspace).  Recording that load drops any entry of another key that named the workspace.
* **A grouping that is no longer resident is reloaded under the name that was cached for the state.**
* **Which file:** ``LocalDataService.groupingDefinitionPath`` returns the file that the run's grouping map
  names for the scheme, or ``instrument.lite.map.file`` for the ``Lite`` scheme
  (``ReservedGroupingScheme.LITE``), and raises an error for a scheme that the map does not have.
  ``LocalDataService.reductionPixelMaskPath`` returns the pixel mask of a reduction's output.  The sources
  look up these files only to load: cached or resident data is reused without them.  They do so before an
  instrument donor is fetched, so that an unknown scheme, or a missing output directory, fails first.
* **Instrument donor:** the grouping, pixel-mask and calibration sources use
  ``InstrumentDonors.instrumentFor(item)``: the item's own instrument, if it sets
  ``instrumentPropertySource``, otherwise a donor in the instrument state of the run.
* **One output per source:** the pixel-mask source runs ``LoadCalibrationWorkspaces`` with only the mask
  requested.
* **The pixel mask is not a cached workspace:** a resident mask is reused, but ``clearADS`` deletes it,
  unlike a calibration table.  A live reduction leaves one mask per update.
* **The monitor is native only, and loaded at each fetch:** a monitor has no lite-mode form.
  ``fetchMonitorWorkspace`` resolves a copy of the item with ``useLiteMode`` set to ``False``, using the
  native resolver, and there is no lite registry.  The reduction crops and filters the monitor in place, so a
  monitor left in the ADS (for example, by a reduction that failed) is never reused.
* **Missing IPTS directory:** the monitor source is always available.  Its ``locate`` raises the
  ``Cannot find IPTS directory`` error, with the same message as ``LocalDataService``'s, at each fetch:
  that error propagates to the caller.
* **A load that does not succeed raises:** a load is only attempted for data that is expected to exist, so
  ``FetchGroceriesRecipe`` raises ``AlgorithmException`` if the algorithm does not succeed, and no caller
  checks the ``result`` that it returns.
* **Provenance:** the grouping, the pixel mask and the monitor have logs, so all three are tagged with
  ``dataSource``.  ``nexusFile`` is the same kind as for neutron data: a kind records where data came
  from, not which product it is.
* **Not sources:** ``fetchCompatiblePixelMask`` generates a blank mask, so like
  ``fetchDefaultDiffCalTable`` it is not a source.  The public return values of
  ``fetchGroupingDefinition``, ``fetchReductionPixelMask`` and ``fetchMonitorWorkspace`` are unchanged.

Design: registered neutron data
===============================

Registration owner
~~~~~~~~~~~~~~~~~~

A dedicated ``@Singleton``, ``NeutronDataRegistrations``, owns the run-number -> registered-workspace
associations, and their validation.  It is used by ``RegisteredSource`` and by the run-metadata lookup (below); it is exposed
through the registration endpoints.  No parameters are added to existing classes to support it.

* Registration should be performed from the *post-processing* script: only that script sees the
  accumulation workspace (its name is generated by ``livereduce`` as
  ``mtd.unique_name(prefix="accumulation_")``).  Re-registering on every update must be harmless.
* The endpoints are ``workspace/registerNeutronData`` (``RegisterNeutronDataRequest``: ``runNumber``,
  ``workspace``) and ``workspace/unregisterNeutronData`` (``UnregisterNeutronDataRequest``: ``runNumber``).
* Registration fails if the workspace does not exist, or if its ``run_number`` log is set to a different
  run.  The registrations of different run numbers are independent: the same workspace may be registered
  under several run numbers, and registering it under one doesn't remove the others.  Removing a
  registration never deletes the workspace.  Removing a registration that does not exist is harmless.
* **Data without a run number** (the ``run_number`` log is missing, or 0: live data between runs, or
  before a run has been set up) is registered under ``ReservedRunNumber.LIVE`` (``999999``).  Any data
  can be registered under it.  It is numeric and later than any real run, so the run-number rules
  (validation, ``Indexer`` applicability) need no special case: the latest calibration and normalization
  for the state apply, where the state is generated from the data's PV logs.  Each update registers the
  workspace once, under its run number, or under ``LIVE`` if it has none, and removes that registration
  at the end of the update.
* **Validate the registration on each lookup:** if the workspace no longer exists (for example,
  ``livereduce``'s memory watchdog has restarted the daemon and cleared the ADS), raise an error that asks
  for the data to be registered again, or for the registration to be removed.  The registration is kept.
  A registration is removed only explicitly, or replaced by another registration for the same run: the data
  for a registered run never silently comes from another source, which could hide an error in the process
  that registered it.
* **The ``run_number`` log is checked once**, when the data is registered under a real run number, and
  not on lookup.  Run changes and accumulation are the business of the registering process, which
  registers its data again on each update.  The clone that ``RegisteredSource`` makes is given the run
  number of the registration.

``RegisteredSource``
~~~~~~~~~~~~~~~~~~~~

* **Clone** the registered workspace, and operate only on the clone: event filtering, prompt-pulse
  removal and ``ApplyDiffCal`` all modify their workspace in place.
* **Never delete, rename or otherwise modify** the registered workspace itself; exclude it from
  ``clearADS`` and from the cache-clearing paths.
* It is **not cacheable**: the registered workspace grows between updates, so a cached clone would be
  stale.
* It is **exclusive**: while a run is registered, its data never comes from a file, and a lite-mode
  request is converted from the registered data.  A lite-mode file on disk could only be from an
  earlier, partial, acquisition.
* **A live-data request for a registered run is an error.**  If the item requests live data
  (``item.liveDataArgs`` is set) for a run that is registered, the fetch raises an error that asks for
  the registration to be removed first.  SNAPRed does not silently choose either source.

Run metadata
~~~~~~~~~~~~

State and instrument parameters are derived from ``LocalDataService.readRunMetadata(runNumber)``.  For a
live run there is no PV file yet, so this falls back to ``readLiveMetadata``, which opens its *own*
listener connection, and the result is cached by run number.  For a registered run, the metadata should
instead be read from the registered workspace's logs (as ``LocalDataService.stateIdFromWorkspace``
already does, using ``RunMetadata.fromRun``).  ``readRunMetadata`` checks the registration owner first,
and only then the cached PV-file / live-data lookup, so that the state is always derived from the data
actually being reduced, and a registered run never uses a cached result.

``ReservedRunNumber.LIVE`` is only for registered data: without a registration, its metadata is an error,
not a PV-file or listener lookup.  Its state can change between acquisitions, so the caches that are
keyed by run number as a stand-in for the state do not cache it by run number alone:
``LocalDataService.generateStateId`` does not cache it, and ``SousChef``'s pixel-group and peak caches
include its state in their keys.  (The grouping and instrument caches in ``GroceryService`` are keyed by
state already.)

Resolved questions
==================

* **Is chunk accumulation suspended while the post-processing script runs?**  This does not need to be
  handled by SNAPRed.  The registered workspace is cloned only on lookup, at the start of a fetch, as
  for the existing cached data; everything after that operates on the clone.  Any coordination
  between ``livereduce``'s accumulation and the post-processing script is a matter of the
  ``livereduce`` setup.
* **Which caches must be reset on a run transition?**  None are known.  Registered data bypasses the
  neutron-data and run-metadata caches, and the other caches manage their own lifetimes.  For
  ``ReservedRunNumber.LIVE``, whose state can change, see *Run metadata*.
* **Beam-monitor normalization** (``normalizeByBeamMonitor``): ``fetchMonitorWorkspace`` only loads the
  monitors from the NeXus file, so SNAPRed's own live-data mode does not support it either.  Registered
  data has the same limitation, and no monitor source is added for it.
* **Can an explicit live-data request be satisfied by a registered workspace?**  No: it is an error, as
  described under ``RegisteredSource``.
