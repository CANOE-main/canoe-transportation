# Integrate transportation with CANOE-main

CANOE-main coordinates multiple sectors in one model database. Its
`yep/transportation` branch registers a transportation sector that builds its
own entities and returns fuel imports and emission declarations. At the reviewed
revision, demand and vehicle lifetimes use source data. Vehicle stock, efficiency,
costs and charging inputs still use placeholders. The branch does not call this
backend's contribution API. [Sector builder at `3752ec69`][sector-build]

## Truck parameters at the integration boundary

The three heavy-truck vocations are inputs to a weighted average. CANOE still
receives one parameter per represented technology and vintage. Replay the freight
normalization before preparing parameters so the input contains separate drayage,
regional and long-haul shares. The optional diesel fit then changes the weights
used for truck costs. [Starting shares](vehicles.md#trucks-need-weight-haul-and-vocation-assumptions) · [Cost fit](technology.md#optional-truck-weight-calibration)

An Ontario comparison against transport commit `8a5587f` used identical default
settings with the cost fit off. All 88 compared model tables retained their
keys. The revised haul mix changed 30 purchase costs, 31 efficiencies, 90
embodied-emission values and 10 fuel-blend shares. Every relative change was
below 0.73% in this case. Other regional mixes can give different results.

**Gasoline medium trucks need a powertrain-specific capacity-to-activity value.**
The upstream builder selects this parameter by region and vehicle class, giving
every medium truck 1.625 billion tonne-km per thousand vehicles at full use.
The backend uses 1.300 for gasoline and 1.625 for the other powertrains. Check
the existing and new gasoline rows, then refit class utilization on surviving
stock. The Ontario total still closes under either assumption, although fitted
gasoline service per thousand trucks differs by 13.4%.
[Payload comparison](activity.md#gasoline-medium-truck-c2a-sensitivity) · [Upstream utilization][up-util] · [Entity construction][up-entities]

## Checks before a multi-sector solve

| Check | What to exercise |
| --- | --- |
| Annual-only demands in representative periods | Run the reducer on a transport database with annual service demands and an empty `demand_specific_distribution` table. Both Ontario builds stopped with `No objects to concatenate` when the reducer tried to combine an empty list of distributions. A four-day control with one synthetic hourly demand distribution completed and preserved the LDV charger mean of 0.200. The reducer needs to handle a valid empty table. [Representative-period reduction][up-reduction] |
| Regional parameter coverage | Compare the regions and vintages with active efficiency rows to those with required lifetime and utilization rows. In a two-province upstream fixture, removing only Quebec's lifetime or annual factor left both Quebec efficiency rows in SQLite. Integrity and foreign-key checks passed in both cases. [Entity construction][up-entities] |
| Falling service demand | Compare each future period's demand with the minimum service forced by surviving capacity. Include road vehicles with an exact annual factor as well as chargers with a floor. In a two-period test of the branch's Temoa equations, one surviving road cohort forced one unit of service in each period. Flat demand was feasible. A drop to 0.9 was infeasible. Repeat with the intended retirements, supply and representative periods. [Issue 58][issue-58] |
| Source-year cutoff | For extrapolated car demand, append a later observation while holding the configured CEUD year fixed. The growth rate should stay fixed. The reviewed upstream builder passes the full history to the estimator. A synthetic addition after 2023 moved its annual rate from 2.0% to 12.3%. [Demand projection][up-demand] · [Sector builder][sector-build] |

The caller-owned API was also exercised against a fresh Ontario database from
the integration branch's initializer. With the documented `technology.notes`
extension and the weight fit enabled, insertion produced 39,508 rows across
25 tables. Parameter support, SQLite integrity and foreign keys passed, and
the caller rolled back the insertion. This check covered the transport handoff.
A combined solve still requires the other sectors and their fuel supplies.

## Align configuration and ownership

| Confirm before preparing transport | Why it matters |
| --- | --- |
| **Regions.** Agree the geographic scope and output codes. | Transport emits `NLLAB` and `PEI` for `NL` and `PE`. Its `BCT` scope includes the territories, so a mapping to CANOE-main's `BC` needs an explicit coverage decision. |
| **Periods and economics.** Match existing vintages, model periods, period step and evaluation years. Use the compiler's currency year and rates. | CANOE-main appends a terminal period for Temoa. Keep it outside the transport model periods. Align opening or closing conditions explicitly so shared period labels refer to the same years. |
| **Schema and shared rows.** Use compatible CANOE v4 row models and ensure `technology.notes` is present. | [`apply_technology_notes_extension`](../../src/validation/schema_contract.py) supplies the approved column where needed. Agree ownership of labels, commodities, emission gases and datasets. Distinct dataset IDs can coexist under the same commodity name, so check the units, flags and physical meaning of each shared definition. |
| **Transport inputs and configuration.** Supply the locked environment, registered source caches, reviewed tables and external-model outputs. | The transport scenario owns the source editions and sector methods. Keep those choices explicit when inheriting shared settings. Serialize preparation or isolate all configured artifact paths. Two database filenames can still share mutable preparation files. |

See the [scenario guide](../scenario_configuration.md) and
[CANOE-main integration reference](../canoe_main_orchestrator.md) for inheritance,
schema dependencies, and the upstream source references.

## Prepare and insert in the sector stage

CANOE-main initializes the schema, regions, periods, time slices and shared emission
commodities before it runs end-use sectors. For callers using this backend's
Python API, the supported sequence is in [`build_transport.py`](../../src/build_transport.py).

1. Call `load_config_bundle(scenario_path, repo_root=transport_root)` to validate
   the scenario and resolve the transport checkout independently of the compiler's
   working directory. Replay the registered prerequisites with
   `prepare_scenario_inputs(bundle, download=False)`.
2. Use the initialized connection and configured template directory in
   `prepare_transport_contribution(connection, bundle=bundle, template_dir=template_dir)`.
   Obtain the directory with `resolve_input_path(bundle, "template")`. Preparation
   reads the caller's time axes, can write configured evidence files, and leaves
   SQLite unchanged.
3. Enable foreign keys before starting the caller's transaction. Insert via
   `insert_transport_contribution(connection, contribution, conflict="error")`
   inside that transaction. It rechecks the prepared rows and registers
   their provenance. Use `ignore_identical` only for agreed identical shared rows.
   Check the returned transport keys, provenance and database integrity before
   committing. If using the [database validator](../../src/validation/database_bootstrap.py)
   for exact key comparisons, include all expected keys in each checked shared table.

The adapter implements `run()`, `get_sector()` and `get_dataset_code()`. It
identifies its sector as `CANOESector.Transportation` (`TRP`). Its `run()`
returns `CANOEModuleOutput` with fuel imports and emission declarations. The
compiler uses those outputs to build electricity and fuel supply, then finalizes
emissions before representative-period reduction and Temoa. [Sector registration][registration] · [CANOE-main compiler][pipeline]

## Connect supply, emissions and time

- **Supply.** Derive imports and consuming regions from the prepared efficiency
  paths. Connect upstream electricity to `T_elc` and preserve the link from
  time-resolved supply through charging to annual vehicle service. Reconcile the
  blend meanings of liquid fuel commodities and the connection from upstream
  hydrogen to `T_h2_700` and the vehicle refueling pathways. Matching a commodity
  name alone leaves its supply and accounting assumptions unresolved.
- **Emissions.** Agree responsibility for upstream and combustion gas activities
  before central CO₂-equivalent calculation. Keep GREET `emission_embodied` rows
  on their vehicle-cycle basis. CANOE-main's activity finalizer handles a different
  table and accounting boundary.
- **Time.** Profiled LDV charging uses inherited slice labels or a complete
  `charging_profiles.time_mapping` for all 8,760 elapsed hours. The
  integration branch rescales hourly factors for technologies with annual
  limits to preserve the full-year weighted mean after reduction. Check the
  reduced mean, peak and annual floor together. A preserved mean still leaves
  the minimum throughput tied to surviving capacity. Explicit charger representations use annual
  constraints and require profiles to be disabled. [Charging and representative time](charging.md#representative-time-can-change-the-annual-mean) · [CANOE-main reducer][reducer]

Start validation with an upstream-initialized database for one region and a short
period grid. Check rollback, supported transport keys, shared rows and carrier
continuity, then exercise the chosen charging and time representation. Use an
integrated Temoa solve with the configured supply to check feasibility.

[pipeline]: https://github.com/CANOE-main/CANOE/blob/3752ec69e3ea837f3ff0c692385e1ea7fe7cfc77/src/canoe/pipeline.py
[registration]: https://github.com/CANOE-main/CANOE/blob/3752ec69e3ea837f3ff0c692385e1ea7fe7cfc77/src/canoe/sector_config.py
[reducer]: https://github.com/CANOE-main/CANOE/blob/3752ec69e3ea837f3ff0c692385e1ea7fe7cfc77/src/canoe/representative_periods/build.py
[sector-build]: https://github.com/CANOE-main/CANOE/blob/3752ec69e3ea837f3ff0c692385e1ea7fe7cfc77/src/canoe/transportation/build.py
[up-util]: https://github.com/CANOE-main/CANOE/blob/3752ec69e3ea837f3ff0c692385e1ea7fe7cfc77/src/canoe/transportation/utilisation.py
[up-entities]: https://github.com/CANOE-main/CANOE/blob/3752ec69e3ea837f3ff0c692385e1ea7fe7cfc77/src/canoe/transportation/entities.py
[up-demand]: https://github.com/CANOE-main/CANOE/blob/3752ec69e3ea837f3ff0c692385e1ea7fe7cfc77/src/canoe/transportation/demand.py
[up-reduction]: https://github.com/CANOE-main/CANOE/blob/3752ec69e3ea837f3ff0c692385e1ea7fe7cfc77/src/canoe/representative_periods/reduction.py
[issue-58]: https://github.com/CANOE-main/CANOE/issues/58
