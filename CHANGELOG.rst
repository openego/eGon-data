=========
Changelog
=========

Unreleased
==========

Added
-----
* Integrate data quality checks for heat_supply datasets
  `#1550 <https://github.com/openego/eGon-data/pull/1550>`_
* Integrate egon-validation framework for data quality checks
  `PR #1375 <https://github.com/openego/eGon-data/pull/1375>`_
* Add custom data-quality validation checks for the ``electricity_supply``
  task group (``RenewableFeedin``, ``PowerPlants``, ``Storages``): schema,
  not-null and value-set checks plus custom rules comparing modelled
  capacities against scenario targets, checking bus references and
  flagging duplicate rows
  `#1526 <https://github.com/openego/eGon-data/issues/1526>`_
* Make egon-data runnable in python 3.10
  `#1352 <https://github.com/openego/egon-data/issues/1352>`_
* Add standardized sources and targets definitions across dataset modules
  `#1283 <https://github.com/openego/egon-data/issues/1283>`_
* Add rail-transport electricity demand dataset (RailTransitDemand) and
  reGon scenarios (status2024, reGon2037, reGon2045). The mobility sector
  carries two rail figures: ``annual_demand`` is the 50-Hz draw that is
  written as load, ``gross_rail_demand`` the total rail consumption used as
  the scenario-scaling reference. Loads are written only for the scenarios
  the run builds -- the intersection of the dataset's own list with
  ``--scenarios`` -- because a scenario the run leaves out has no bus rows
  in ``grid.egon_etrago_bus`` for the loads to attach to. The dataset
  reports its classification, centroid-fallback and bus-assignment counts,
  and the sanity check reports the energy per carrier and asserts that
  ``grid.egon_etrago_bus`` carries the referenced buses for the scenario
  each load is written under. Alongside the two eTraGo tables it writes
  ``grid.egon_rail_transport_load_points``: one row per load row, carrying
  the geometry the load was placed at and how it got there -- whether the
  energy went to mapped rectifiers or stayed at a city centroid, and whether
  the bus was found by containment or by nearest neighbour. Without it the
  placement is a calculation that happens in memory and leaves only counts
  in the run log.
  `#1414 <https://github.com/openego/eGon-data/issues/1414>`_
* Add a fixed floor for heat pumps along the scenario chain
  status2024 -> reGon2037 -> reGon2045, so a building with a heat pump keeps it
  (at least at its inherited capacity) in later scenarios. eGon2035 is not on the
  chain and keeps its independent distribution.
  `#1477 <https://github.com/openego/eGon-data/issues/1477>`_
* Add validation rules for the individual heat pump tables
  (``egon_building_heat_peak_loads``, ``egon_hp_capacity_buildings``,
  ``egon_etrago_timeseries_individual_heating``) to HeatPumpsCascade: value
  ranges, the sizing rule, capacity targets per federal state, the heat pump
  floor chain, district heating overlap and the energy balance of the time
  series. Replaces the scenario-dependent row count of the peak load table.
  `#1526 <https://github.com/openego/eGon-data/issues/1526>`_
* Add validation rules for HGVCharging: formal checks of the site,
  charging point and profile tables; site counts, annual energy, connection
  power and grid assignment per scenario; references between sites,
  charging points, events and profiles; the event properties the flex model
  relies on, the event energy and the slot chains; and for the eTraGo
  output one flex model per MV grid district and HV site with exactly one
  link, store and driving load, link power, store capacity, driving and
  highway-day load energy per AC bus, timeseries and scenario coverage,
  and that every flex model can follow its store band (shared with the
  M1/N1 rules in ``band_feasibility``, with a unit test against an LP).
  The event rules share one aggregate query per scenario.
  `#1526 <https://github.com/openego/eGon-data/issues/1526>`_
* Add dataset EthosBuilda, importing the ETHOS.BUILDA synthetic building
  stock from Zenodo
  `#1310 <https://github.com/openego/eGon-data/issues/1310>`_
* Use MaStR data for home_batteries for allocation for all scenarios (status + future)
  `#1470 <https://github.com/openego/eGon-data/issues/1470>`_
* Distinguish grid-scale battery storage (new carrier 'BESS') from home batteries
  throughout the pipeline: real MaStR-based BESS carry-forward (aged, all scenarios)
  alongside home batteries, and separate eTraGo carriers/cost parameters
  ('BESS' vs'home_battery') instead of one generic 'battery' carrier
  `#1478 <https://github.com/openego/eGon-data/issues/1478>`_
* Add new eMobility dataset for public buses (vehicle class M3): static depot
  charging loads per scenario, written per-depot to
  demand.egon_ev_bus_charging_depot for eDisGo and aggregated per eTraGo bus
  under the new carrier 'land_transport_bus'
  `#1461 <https://github.com/openego/eGon-data/issues/1461>`_
* Write flexibility diagnostics alongside the eTraGo model for the new
  eMobility methodology: the grid-side dumb charging load, its flexible
  share and the driving load per MV grid district
  (`demand.egon_ev_mit_lgv_flex_timeseries`), an annual energy balance
  per grid district, charging use case and vehicle type
  (`demand.egon_ev_mit_lgv_energy_balance`) and the charging load per
  use case (`demand.egon_ev_mit_lgv_charging_profile_use_case`)
  `#1460 <https://github.com/openego/eGon-data/issues/1460>`_
* Add validation rules for the public bus charging tables
  (``egon_ev_bus_charging_depot`` and the ``land_transport_bus`` loads in
  ``egon_etrago_load``/``_timeseries``) to PublicBusCharging: column types and
  values, depot count and annual energy per scenario, consistency of the
  series with peak load and annual demand, voltage level and bus assignment,
  comparison with the input files, hourly match of the eTraGo loads with the
  depot sums, and no bus loads in scenarios without bus data.
  `#1526 <https://github.com/openego/eGon-data/issues/1526>`_

* Add electric HGV charging demand model (vehicle classes N2, N3, N3S) for the
  NEP-2025-aligned scenarios reGon2037 and reGon2045, as a sibling dataset to
  the hydrogen-based HeavyDutyTransport
  `#1436 <https://github.com/openego/eGon-data/issues/1436>`_
* Add data center demand and waste heat for reGon2037 and reGon2045
  `#1428 <https://github.com/openego/eGon-data/issues/1428>`_

Changed
-------

* Supply decentral heat in reGon2037 and reGon2045 by technology shares
  instead of a heat pump capacity target: per MV grid, buildings get a heat
  pump until the heat pump share of the decentral heat demand is reached,
  then a resistive heater until its share is reached, and gas boilers
  otherwise. Resistive heater buildings are supplied via the rural heat bus,
  gas boiler buildings only via the CH4 load. The technologies and their
  order are defined once in ``INDIVIDUAL_HEATING_SHARE_TECHNOLOGIES``.
  HeatEtrago now depends on HeatPumpsCascade and stops if the capacities it
  writes are missing. Affected datasets: ScenarioParameters, HeatSupply,
  HeatPumpsCascade, HeatEtrago, HtsEtragoTable and FinalValidations
  `#1563 <https://github.com/openego/eGon-data/issues/1563>`_
* Size decentral heat pumps in reGon2037 and reGon2045 with the COP of the
  MV grid's weather cell in the hour of the building's peak heat demand
  instead of a fixed COP of 1.7: peak heat demand times the flexibility
  factor of 24/18, divided by that COP. eGon2035 and the status quo
  scenarios keep the fixed COP. Affected datasets: HeatPumpsCascade, HeatEtrago,
  HtsEtragoTable
  `#1563 <https://github.com/openego/eGon-data/issues/1563>`_
* Supply all decentral buildings in reGon2045 that do not get a heat pump
  with a resistive heater instead of a gas boiler, set by the new heat
  parameter ``individual_heating_remainder``. The resistive heater share
  then follows from the heat pump share instead of being fixed at X %.
  The new check SANITY_HP_TECHNOLOGY_SHARES reports the technology shares
  of every scenario and fails if such a scenario still has gas boilers.
  Affected datasets: ScenarioParameters, HeatPumpsCascade, HeatEtrago,
  HtsEtragoTable
  `#1563 <https://github.com/openego/eGon-data/issues/1563>`_
* Store the electrical resistive heater capacity per building in
  reGon2037 and reGon2045 in the new table
  ``demand.egon_resistive_heater_capacity_buildings``, like the heat pumps
  in ``demand.egon_hp_capacity_buildings``. The resistive heater capacity
  per MV grid is the sum of these building capacities. The new checks
  SANITY_RH_CAPACITY_POSITIVE, SANITY_RH_NOT_WITH_HP and SANITY_RH_GRID_SUM
  validate the table. Affected datasets: HeatSupply, HeatPumpsCascade,
  HeatEtrago, HtsEtragoTable
  `#1563 <https://github.com/openego/eGon-data/issues/1563>`_
* Replace the central gas boilers in reGon2045 by resistive heaters as
  backup of each district heating grid, set by the new heat parameter
  ``district_heating_backup``. The backup covers the gap between the peak
  heat demand of the grid and its firm capacity (CHP, geothermal, resistive
  heaters and heat pumps with the COP in the peak hour). Scenarios without
  the parameter keep the gas boilers. HeatSupply now depends on
  HeatTimeSeries and RenewableFeedin. SANITY_DH_SUPPLY_UNIQUE_CARRIER and
  SANITY_DH_SUPPLY_SCENARIO_TARGET allow reGon2045 without gas boilers and
  with more resistive heaters than the target. Affected datasets:
  ScenarioParameters, HeatSupply, HeatPumpsCascade, HeatEtrago
  `#1590 <https://github.com/openego/eGon-data/issues/1590>`_
* Take the targets of large heat pumps and electric boilers in district
  heating for reGon2037 and reGon2045 from the NEP 2025 (2nd draft,
  table 4, scenario C: 8.3 / 9.8 GW heat pumps, 13.8 / 13.5 GW electric
  boilers) instead of the "Kurzstudie_KWK" sheet, which gave 1.2 GW each
  for both scenarios. The values are read from the new rows
  "Grosswaermepumpen" and "Elektrokessel" of the NEP sheets in
  NEP_V2025_scnC2037.xlsx, which needs the updated data bundle. Solar and
  geothermal targets are unchanged. Affected datasets: ScenarioCapacities;
  HeatSupply and downstream have to be rerun
  `#1563 <https://github.com/openego/eGon-data/issues/1563>`_
* Lower the estimated full load hours of CHP plants in the district heating
  cascade from 8760 h to 2000 h for all scenarios (Evaluierung der KWK
  2026, AGFW-Hauptbericht 2024). With 8760 h, CHP plants covered the whole
  demand of many small and medium grids, so these got no heat pumps. The
  value only changes the distribution of the targets to the grids, not
  their sums. Affected datasets: HeatSupply
  `#1563 <https://github.com/openego/eGon-data/issues/1563>`_
* Skip the ``rural_gas_boiler`` loads in HtsEtragoTable when there is no
  gas boiler demand, as in reGon2045 without German CH4 buses, instead of
  failing with a KeyError. Affected datasets: HtsEtragoTable
  `#1590 <https://github.com/openego/eGon-data/issues/1590>`_
* Write no ``CH4`` time series of zeros for MV grids without gas boilers
  in demand.egon_etrago_timeseries_individual_heating.
  SANITY_HP_TIMESERIES_COVERAGE no longer requires a ``CH4`` series per
  MV grid. Affected datasets: HeatPumpsCascade
  `#1590 <https://github.com/openego/eGon-data/issues/1590>`_
* Changes to improve the matching of the Kraftwerksliste from the NEP
  and the corresponding MaStR-data for CHP.
  '#1494 <https://github.com/openego/eGon-data/issues/1494>`_
* Determine residential buildings by intersecting OSM buildings with
  ETHOS.BUILDA instead of filtering by OSM tags alone, keeping the ETHOS
  attributes and the provenance of each match, retain the previous filter's
  amenity-based capture of care homes, and read residential buildings
  alongside the filtered ones in the household load area demand, the
  building mapping and the PV rooftop potentials
  `#1310 <https://github.com/openego/eGon-data/issues/1310>`_
* Set annual electricity demands in scenario parameters
  `#1359 <https://github.com/openego/eGon-data/issues/1359>`_
* Introduce TaskGroups to group Datasets in the pipeline
  `#1360 <https://github.com/openego/eGon-data/issues/1360>`_
* Update setting indices in etrago tables to avoid collisions
  `#1284 <https://github.com/openego/eGon-data/issues/1284>`_
* Update zensus data to 2022. Data required conversion to 2011 format to keep code changes minimal. Conversion was done outside of egon-data. Databundle update is WIP.
  `#1240 <https://github.com/openego/eGon-data/issues/1240>`_
* Unify and update to latest official open_mastr release
  `#1274 <https://github.com/openego/eGon-data/issues/1274>`_
* Use OSM data from 2025
  `#1363 <https://github.com/openego/eGon-data/issues/1363>`_
* Adapt electricity demand timeseries to new scenarios: generalize
  DemandRegio's sector parameter lookup and the household demand
  factor columns to the configured scenarios, and remove obsolete
  status2019/status2023/eGon100RE handling
  `#1433 <https://github.com/openego/eGon-data/issues/1433>`_
* Adapt scenario_capacities to new scenarios; implementing the
  new Kraftwerksliste from the NEP2025; remove obsolete
  scenario (status2019/status2023/eGon100RE) handling
  `#1415 <https://github.com/openego/eGon-data/issues/1415>`_
* Adapt heat_demand TaskGroup to new scenarios: generalize district
  heating areas and heat demand timeseries to the configured scenarios,
  and remove obsolete status2019/eGon100RE handling
  `#1413 <https://github.com/openego/eGon-data/issues/1413>`_
* Adapt electricity_flexibility TaskGroup to new scenarios: generalize
  dynamic line rating and DSM potential calculations to the configured
  scenarios, and remove obsolete status2019/eGon100RE handling
  `#1424 <https://github.com/openego/eGon-data/issues/1424>`_
* Adapt Electricity_Neighbors TaskGroup to new scenarios: generalize
  foreign bus/line/generator/load/storage insertion to the configured
  scenarios, extend TYNDP-based generation/storage/demand to reGon2037 and
  reGon2045 via linear interpolation/extrapolation of the existing
  2030/2040 data points, and remove obsolete
  status2019/status2023/eGon100RE handling
  `#1438 <https://github.com/openego/eGon-data/issues/1438>`_
* Adapt combined_heat_and_power to reGon-scenarios: different handling of
  eGon-/reGon-scenarios due to the Kraftwerksliste from the NEP now
  containing MaStR-IDs to match MaStR- with NEP-data. Remove all status-
  quo (except status-quo2024) and eGon100RE mentions.
  '#1447 <https://github.com/openego/eGon-data/issues/1447>'_
* Adapt Heat_Supply TaskGroup to new scenarios: extend the eGon2035
  NEP-based cascade (heat pump capacity target + remainder gas boilers)
  to reGon2037 and reGon2045, make PV-rooftop-based building weighting
  scenario-aware, and remove obsolete eGon100RE/pypsa-eur-sec handling
  `#1449 <https://github.com/openego/eGon-data/issues/1449>`_
* Adapt eTraGo_Input TaskGroup to new scenarios: generalize CHP-to-eTraGo
  insertion to the configured scenarios, and remove obsolete eGon100RE
  handling
  `#1450 <https://github.com/openego/eGon-data/issues/1450>`_
* Unify NEP input data into a single ``NEP`` folder in the data bundle
  `#1479 <https://github.com/openego/eGon-data/issues/1479>`_
* Adapt eMobility MIT to the reGon scenarios: add trip, scenario
  variation and lowflex configuration for status2024, reGon2037 and
  reGon2045, replace the per-scenario ``generate_model_data_*_remaining``
  tasks with one generically generated task per configured scenario,
  derive the flexible/dumb charging distinction from the scenario name
  instead of a hard-coded scenario list, and remove obsolete
  status2019/status2023/eGon100RE handling
  `#1483 <https://github.com/openego/eGon-data/issues/1483>`_
* Allign Methodology for laoding NEP target values for Battery storage for all scenarios
  `#1471 <https://github.com/openego/eGon-data/issues/1471>`_
* Attach the data center loads to existing AC buses and drop the dedicated
  data center buses and connection lines
  `#1557 <https://github.com/openego/eGon-data/issues/1557>`_
* Adapt the gas_grid TaskGroup to the reGon scenarios. Update data sources
  for hydrogen core network and methane grid transformation (NEP Gas/H2 2025,
  FNB 2024, TYNDP 2024). Improve models and parameters of the gas sector. Generalize
  classes for scenario handling. Remove deprecated scenarios. Describe features
  of gas grids in documentation.
  `#1400 <https://github.com/openego/eGon-data/issues/1400>`_
  `#1444 <https://github.com/openego/eGon-data/issues/1444>`_
  `#1463 <https://github.com/openego/eGon-data/issues/1463>`_
  `#1500 <https://github.com/openego/eGon-data/issues/1500>`_
* Adapt the gas_supply TaskGroup to the reGon scenarios. Update data sources
  for hydrogen production according to NEP target values and existing measures,
  including at federal-state level. Update biomethane fleet source. Differentiate
  between pore and cavern infrastructure for H2 storage adaptation. Generalize
  classes for scenario handling. Remove deprecated scenarios. Describe features
  of gas stores and gas supply in documentation.
  `#1445 <https://github.com/openego/eGon-data/issues/1445>`_
* Adapt the gas_demand TaskGroup to the reGon scenarios. Update demand targets
  according to NEP (status reads AG Energiebilanzen). Distribute the FfE data 
  spatially and temporally, with local fallback values. Generalize classes for 
  scenario handling. Remove deprecated scenarios. Describe features of gas demand 
  in documentation.
  `#1446 <https://github.com/openego/eGon-data/issues/1446>`_
* Adapt the gas_sector_coupling TaskGroup to the reGon scenarios. Write the
  electrolyzer capacity of the NEP Strom per federal state in the scenario
  capacities. Couple H2<->CH4 processes to the buses of the H2 core network.
  Remove H2 feed-in and oxygen links.
  `#1452 <https://github.com/openego/eGon-data/issues/1452>`_
* Allocate the hydrogen power plants of the reGon scenarios to power plant
  sites, following various measures (conversion of natural gas plants, new builds
  according market survey and freed grid connections, distribute load-near
  on plausible sites). Connect them to the H2 buses as links with their own
  carriers per type (H2_OCGT_conversion, H2_OCGT_new, H2_OCGT_load_near) and
  efficiencies.
  `#1465 <https://github.com/openego/eGon-data/issues/1465>`_
* Replace the eMobility dataset for motorized individual travel by a new
  one covering vehicle class M1 (passenger cars) and N1 (light
  commercial vehicles < 3.5 t). Vehicle pool, events, vehicle counts per
  municipality, charging locations and the allocation of vehicles to
  municipalities are delivered as input data and downloaded from Zenodo
  instead of being derived from KBA registration statistics; the
  charging infrastructure is generated together with the vehicles, so
  events, vehicles and charging points are mutually consistent.
  `eGon2035` keeps the previous methodology and input data. All tables
  are renamed to the `egon_ev_mit_lgv_` prefix and the foreign key
  column `egon_ev_pool_ev_id` to `ev_id`; `demand.egon_ev_mit_lgv_metadata`
  now stores the simBEV and GeoLIS run configurations whole, as JSONB
  `#1460 <https://github.com/openego/eGon-data/issues/1460>`_
* Build the M1/N1 eTraGo model of the new eMobility scenarios from
  placements -- each vehicle's charging event at its delivered charging
  location -- instead of vehicles allocated to MV grid districts, which
  routinely charge outside their district. One district model per MV grid
  district holds its charging locations at voltage levels 4-7; locations at
  levels 1-3 (> 20 MW per grid connection) get a transmission model of
  their own with the new carriers `BEV_charger_transmission` and
  `land_transport_EV_transmission`, on the EHV substation bus above
  120 MW. The store capacity is the peak plugged-in battery capacity.
  Placements are stored as one event-id array per location
  (`demand.egon_ev_mit_lgv_location_events`); only charging events are
  imported; the vehicle allocation to grid districts is no longer written
  for the new scenarios. The charging locations move from
  `MITChargingInfrastructure` into `MotorizedIndividualTravel`, which also
  gets validation rules
  `#1460 <https://github.com/openego/eGon-data/issues/1460>`_
* Improve spatial distribution of real home batteries: each MaStR home
  battery is assigned to the building of the pv plant at the same MaStR
  location (``LokationMastrNummer``) or of the same operator
  (``AnlagenbetreiberMastrNummer``), the remaining ones to a random free
  pv building of their grid with a plausible ratio of battery to pv
  capacity; batteries above 1 MW get no building; bus and building are
  stored in ``supply.egon_storages``, rows without capacity are no longer
  written
  `#1609 <https://github.com/openego/eGon-data/issues/1609>`_
* Rename the grid-scale battery carrier 'BESS' to 'battery', aligning German
  and foreign batteries; cost parameters renamed accordingly
  ('battery inverter', 'battery storage', capital_cost 'battery')
  `#1582 <https://github.com/openego/eGon-data/issues/1582>`_
* Use separate ``max_hours`` values for home batteries (2.5 h) and large-scale
  batteries (2 h) instead of 6 h for all batteries
  `#1600 <https://github.com/openego/eGon-data/issues/1600>`_
* Supply buildings with decentral resistive heaters via their own heat bus
  per MV grid (``rural_resistive_heat``, without heat store) instead of the
  ``rural_heat`` bus, where their demand was covered by the heat pumps.
  The resistive heater demand is a separate load on the new bus, and the
  ``rural_resistive_heater`` links feed it with the efficiency of the
  scenario parameters (0.9). Both carriers are added to the eTraGo carrier
  table. Affected datasets: EtragoSetup, HeatEtrago, HtsEtragoTable and
  FinalValidations
  `#1599 <https://github.com/openego/eGon-data/issues/1599>`_


Bug Fixes
---------

* Start the HGV flex model stores full (``e_initial = e_nom``): the store
  started at the first event's state of charge, after its deficit, and the
  driving load removed the same deficit again in hour 0, which made almost
  every HGV flex model infeasible
  `#1596 <https://github.com/openego/eGon-data/issues/1596>`_
* Run the heat pump floor chain in order across datasets: HeatPumpsCascade now
  depends on HeatPumpsStatusQuo, so cascade scenarios can no longer read a
  status quo that is still being written and silently lose their inherited
  floor. A partially written predecessor is detected and raises instead of
  being treated as an empty floor.
  `#1477 <https://github.com/openego/eGon-data/issues/1477>`_
* Raise an MV grid's heat pump capacity target to its inherited floor instead
  of failing the run when the top-down target falls below the floor, and log
  the overshoot as a warning. Also warn when part of a grid's target cannot be
  assigned to any building, e.g. because all remaining candidates are below
  the minimum heat pump size.
  `#1477 <https://github.com/openego/eGon-data/issues/1477>`_
* Exclude buildings with zero heat peak load from heat pump allocation, so they
  no longer end up in egon_hp_capacity_buildings with a capacity of 0.
  `#1477 <https://github.com/openego/eGon-data/issues/1477>`_
* Create the heat pump output tables in a single shared task instead of racing
  checkfirst=True creates from the per-scenario delete tasks, which could fail
  with a UniqueViolation under the LocalExecutor.
  `#1477 <https://github.com/openego/eGon-data/issues/1477>`_
* M1/N1: build the state-of-charge band and the plugged-in capacity on
  half-open event intervals, as the delivered events share their boundary
  timestep; the band previously exceeded the fleet battery capacity
  (`e_max_pu > 1`). Bring the grid-side nameplate power and the
  battery-side charging demand onto the same side of the charger
  (`eta_cp`), which understated the charging load by 10 %, and re-enable
  the load validation
  `#1460 <https://github.com/openego/eGon-data/issues/1460>`_
* M1/N1: shorten the parking window of `street` events on import to the
  one GeoLIS placed them with (at most 4 h, or the charging time, between
  9:00 and 21:00); with the delivered windows most street locations held
  more vehicles at once than they have charging points; a new rule checks
  that no location does. Cap each deficit
  at what its stop can recharge, check it against the battery capacity,
  and store validation results with a plain bool
  `#1460 <https://github.com/openego/eGon-data/issues/1460>`_
* M1/N1: cap the charging demand of every event on import at what its
  parking window can recharge (``P * eta_cp * window``) and keep the
  delivered value in ``charging_demand_delivered``: ~0.1 % of the
  delivered events could not be recharged within their stop, by up to one
  timestep, which made flexibility bands built from them infeasible. The
  cap was applied only inside the eTraGo model before, so eDisGo and
  other readers of the event table still saw them. A new rule checks
  that every event is deliverable
  `#1460 <https://github.com/openego/eGon-data/issues/1460>`_
* M1/N1: recognise a left-over extraction of an earlier delivery instead
  of importing it, fail on missing columns and on duplicate charging
  location ids before the import, and delete eTraGo links orphaned by a
  crashed run
  `#1460 <https://github.com/openego/eGon-data/issues/1460>`_
* Fixes distribution of small heat pumps due to incremental small heat demands
  by implementing a minimal heat demand for the installation of a heat pump
  `#1496 <https://github.com/openego/eGon-data/issues/1496>`_
* Fix URL of BASt traffic data
  `#1347 <https://github.com/openego/eGon-data/issues/1347>`_
* Discard scenario_path tasks
  `#1353 <https://github.com/openego/eGon-data/issues/1353>`_
* Fix sanity checks of eMob MIT and mitigate those for el+heat demand
  `#1365 <https://github.com/openego/eGon-data/issues/1365>`_
  `#1354 <https://github.com/openego/eGon-data/issues/1354>`_
* Fix chp.extension-XX working forever sometimes
  `#1368 <https://github.com/openego/eGon-data/issues/1368>`_
* Fix problem related to deprecated functions in the latest version of pgrouting
  `#1392 <https://github.com/openego/eGon-data/issues/1392>`_
* Fix problem with atlite and xarray, era5 data is downloadable again
  `#1250 <https://github.com/openego/eGon-data/issues/1250>`_
* Fix dynamic line rating only being calculated for a single scenario
  due to a stray early return inside the per-scenario loop
  `#1424 <https://github.com/openego/eGon-data/issues/1424>`_
* Fix automated tests failing on all branches because constructing a
  Dataset unconditionally opened a database connection to register its
  sources/targets; registration is now skipped with a warning when no
  database is available
  `#1435 <https://github.com/openego/eGon-data/issues/1435>`_
* Fix ONEP area key lookup so status scenarios work in wind offshore:
  accept both plain codes and codes with a bracketed description
  `#1480 <https://github.com/openego/eGon-data/issues/1480>`_
* Fix eTraGo ID sequences getting out of sync with the IDs actually
  written, which made concurrent inserts fail with ``duplicate key value
  violates unique constraint``: ``h2_neighbours_egon2035`` derived a range
  of IDs from a single reserved one, and foreign pumped hydro storages
  drew their ``storage_id`` from the ``store`` sequence. ``next_etrago_id``
  now ignores the case of the component name and always returns a list
  when a count is given
  `#1487 <https://github.com/openego/eGon-data/issues/1487>`_
* Fix ``fill_etrago_gen`` crashing with an ``IndexError`` for offshore wind
  power plants sited at ONEP/NEP connection points west of 5.5° longitude,
  which fell outside the hardcoded ``Germany-offshore`` ERA5 cutout extent
  and therefore had no ``wind_offshore`` feed-in timeseries; the cutout and
  the matching weather-cell filter in ``renewable_feedin.py`` now cover the
  full extent of the connection points defined in ``map_ONEP_areas()``
  `#1498 <https://github.com/openego/eGon-data/issues/1498>`_
* Fix eMobility MIT writing a duplicate ``land_transport_EV`` load for
  dumb charging scenarios: the lowflex pass took the same branch as the
  regular pass and inserted a second identical load under the scenario's
  own name, doubling transport demand in status quo scenarios
  `#1483 <https://github.com/openego/eGon-data/issues/1483>`_
* Fix conventional non-CHP and pumped hydro power plant allocation for the
  reGon2037/reGon2045 scenarios: the NEP2025 Kraftwerksliste has no
  ``bnetza_id`` column (only ``mastr_id``) and stores the CHP flag as
  lowercase ``ja``/``nein``, so ``select_nep_power_plants`` /
  ``select_nep_pumped_hydro`` crashed with ``UndefinedColumn`` and, once
  that was worked around, allocated nothing because every ``chp = 'Nein'``
  filter missed. ``bnetza_id`` is now only selected for eGon2035,
  pumped hydro uses ``mastr_id`` for the reGon path, and the CHP flag is
  normalized to ``Ja``/``Nein`` on import
  `#1510 <https://github.com/openego/eGon-data/issues/1510>`_
* Fix 123 TWh of household demand missing from ``grid.egon_etrago_load``:
  ``ElectricalLoadEtrago`` now depends on the ``HouseholdDemands`` dataset,
  not a bare task, and ``demands_per_bus`` raises on an empty source
  `#1527 <https://github.com/openego/eGon-data/issues/1527>`_
* Fix household profiles ignoring the scenario: fixed at 123.9 TWh for every
  year, they are now scaled in ``mv_grid_district_HH_electricity_load`` to
  ``demand.egon_demandregio_hh`` (110.5 TWh status2024, 83.0 TWh reGon2037)
  `#1527 <https://github.com/openego/eGon-data/issues/1527>`_
* Align timeseries of other calendar years to the weather year 2011, so
  that weekends fall on the same model days in all sectors: foreign
  electricity demands from TYNDP (2018 calendar) and ENTSO-E (status
  scenario year, the leap day is no longer dropped) and the industrial
  gas demand from FfE (2012) are shifted by whole days to the weekdays of
  2011. The CTS heat demand profiles are created for 2011 instead of 2017,
  the 2011 temperatures are added to the demandregio cache in the data
  bundle as the FfE API does not provide them
  `#1523 <https://github.com/openego/eGon-data/issues/1523>`_
* Fix household profiles ignoring the scenario: fixed at 123.9 TWh for every
  year, they are now scaled in ``mv_grid_district_HH_electricity_load`` to
  ``demand.egon_demandregio_hh`` (110.5 TWh status2024, 83.0 TWh reGon2037)
  `#1527 <https://github.com/openego/eGon-data/issues/1527>`_
* Stop the eMobility MIV dataset from deleting the HGV flexibility stores:
  ``delete_model_data_from_db`` removed every ``battery_storage`` store on a
  German bus, including HGVCharging's on its ``HGV_charger`` buses. It now
  deletes only stores on MIV's own ``Li_ion`` buses
  `#1526 <https://github.com/openego/eGon-data/issues/1526>`_
* Fix the pipeline length used for the capital costs of ``PtH2_waste_heat``
  links: ``find_heat_connection`` stored the distance of the last checked
  electrolyser candidate instead of the nearest one
  `#1554 <https://github.com/openego/eGon-data/issues/1554>`_
* Fix ground-mounted PV missing ~10 % of its target in reGon2037/reGon2045:
  the target per federal state is now derived from the NEP PV total per
  state minus rooftop PV (TSO draft split) instead of the draft split for
  ground-mounted PV, and capacity that cannot be built on a state's
  potential areas is redistributed to the other states
  `#1575 <https://github.com/openego/eGon-data/issues/1575>`_
* Fix ``allocate_home_batteries_to_buildings`` failing with ``invalid memory
  alloc request size`` for scenarios with many pv rooftop buildings: the
  geometries of pv buildings are now joined in the database instead of
  passing all building IDs as an IN-list
  `#1571 <https://github.com/openego/eGon-data/issues/1571>`_
* Add prosumer demand, EV demand and rooftop PV of the TYNDP 2024
  sub-nodes to the neighbouring countries
  `#1567 <https://github.com/openego/eGon-data/issues/1567>`_
* Fix duplicate 220 kV bus at Lübeck Siems in ``FixEhvSubnetworks``
  `#1568 <https://github.com/openego/eGon-data/issues/1568>`_
* Exclude the isolated Corsica bus from the foreign central buses
  `#1568 <https://github.com/openego/eGon-data/issues/1568>`_
* Fix efficiency, ``p_nom`` and marginal cost of gas CHP links
  `#1568 <https://github.com/openego/eGon-data/issues/1568>`_
* Fix efficiency and marginal cost of power-to-heat links
  `#1568 <https://github.com/openego/eGon-data/issues/1568>`_
* Merge reversed foreign DC links, extendable at zero cost, into one link
  `#1568 <https://github.com/openego/eGon-data/issues/1568>`_
* Fix district heating areas lost by exact geometry joins with heat buses
  `#1568 <https://github.com/openego/eGon-data/issues/1568>`_
* Fix home battery capacities missing the scenario targets: status quo
  scenarios use MaStR home batteries only, for future scenarios the
  residual capacity to the national target is scaled to hit the target
  exactly and grids without free pv buildings get no residual; each real
  home battery is assigned to only one building and MaStR batteries
  outside of all mv grid districts are assigned to the nearest grid
  within 1 km instead of ``bus_id = -1``
  `#1589 <https://github.com/openego/eGon-data/issues/1589>`_
* Fix MV grid district geometries differing between egon-data runs even
  for identical substation input. Municipalities and municipality
  fragments without a substation of their own are assigned to the
  "nearest" neighbouring polygon, but the deciding queries applied
  ``DISTINCT ON`` one level above the subquery holding their
  ``ORDER BY``. PostgreSQL leaves the surviving row of such a query to
  the planner, so the assignment silently changed whenever the plan did.
  On top of that the primary ordering key, the distance between the two
  polygons, is exactly 0 for every candidate of the ``touches`` strategy
  and hence could not break any tie -- on a Schleswig-Holstein run 78 %
  of these assignments have at least two candidates at distance 0.
  ``DISTINCT ON`` and ``ORDER BY`` now live in the same query, and the
  ordering keys are extended by the distance between the polygon
  centroids and by ``bus_id`` so that a total order remains even for
  symmetric geometries. The same treatment is applied where a cut
  polygon containing several substations left ``UPDATE ... FROM`` to
  pick one of them unpredictably. The two ``sum()`` aggregates computing
  ``area`` are ordered as well, because adding ``double precision``
  values is not associative and the column otherwise wobbled by an ULP
  on an otherwise byte-identical geometry. Note that grid districts change
  compared to earlier runs: the previous choice was arbitrary, so
  fixing it necessarily settles some assignments differently
  `#804 <https://github.com/openego/eGon-data/issues/804>`_
* Make the input egon-data hands to osmTGmod reproducible.
  ``transfer_busses_complete`` was built with ``DISTINCT ON (osm_id)``
  one level above the subquery holding its ``ORDER BY``, so which of
  several rows sharing an ``osm_id`` survived was left to the query
  planner. Such duplicates are common: a substation can appear in both
  source tables, and ``hvmv_substation.sql`` unions the ``osm_polygon``
  and ``osm_line`` geometry of the same way, which yields two rows with
  a different centroid - the one value osmTGmod reads. The table is now
  built with a deterministic total order, its CSV export is ordered by
  ``osm_id`` so the rows reach osmTGmod's ``transfer_busses`` table in a
  fixed order, and the ``bus_id`` sequences of both transfer bus tables
  are filled in a reproducible order instead of in scan order. Note
  that this does not close the issue on its own: should osmTGmod's
  abstraction be non-deterministic internally, its results will still
  differ despite identical input
  `#769 <https://github.com/openego/eGon-data/issues/769>`_
* Fix the OSM download failing with ``HTTP Error 308``: update the
  Geofabrik URLs to their new location
  `#1587 <https://github.com/openego/eGon-data/issues/1587>`_
* Stop the eMobility MIV dataset from deleting the HGV flexibility stores:
  ``delete_model_data_from_db`` removed every ``battery_storage`` store on a
  German bus, including HGVCharging's on its ``HGV_charger`` buses. It now
  deletes only stores on MIV's own ``Li_ion`` buses
  `#1526 <https://github.com/openego/eGon-data/issues/1526>`_
* Fix residential buildings missing from ``osm_buildings_filtered`` since
  ETHOS.BUILDA, which ding0 and eDisGo dropped together with their demand,
  heat pumps and PV rooftop: they are now added to it, and a validation
  checks the subset relation
  `#1574 <https://github.com/openego/eGon-data/issues/1574>`_
* The CHP extension copies existing CHPs < 10 MW as templates for new
  units. For both district heating and industry the template pool was not
  limited to the federal state: the industry query had no spatial filter
  and the district heating query cross-joined all CHPs with the state's
  district heating areas without a join condition. The pool also
  contained biomass CHPs, CHPs from the NEP list and units added by the
  extension itself, so results depended on the order of the parallel
  per-state tasks.
  Adds ``select_template_chp()``, which selects only gas CHPs with MaStR as
  el. capacity source located in the federal state, with a fallback to
  all of Germany if a state has none. Carrier and capacity limit are
  module-level constants.
  `#1607 <https://github.com/openego/eGon-data/issues/1607>`_
* Fix the demand update of industrial areas in the small CHP extension:
  areas are selected by electricity demand, but the demand was reduced by
  the thermal output of the new CHP. It is now reduced by the electrical
  output (el. capacity times full load hours)
  `#1607 <https://github.com/openego/eGon-data/issues/1607>`_
* Limit existing small CHPs from MaStR to the ``small_chp`` target per
  federal state in reGon2037 and reGon2045: only operating gas CHPs are
  considered and placed in random order as long as they fit into the
  target, instead of placing all of them regardless of the target. Small
  CHPs of other fuels are no longer inserted as gas
  `#1607 <https://github.com/openego/eGon-data/issues/1607>`_
* Fix grid-scale batteries abroad missing in the status-quo scenarios (only
  GB had a capacity): use one status-quo value per country from Eurostat
  ``nrg_inf_bt`` (2024, from 1 MWh upwards) and Modo Energy for GB
  `#1584 <https://github.com/openego/eGon-data/issues/1584>`_
* Filter hydro power plants by geometry before scaling them to the target,
  so the capacity of units without coordinates is no longer lost
  `#1603 <https://github.com/openego/eGon-data/issues/1603>`_
* Fix NaN heat demand time series of district heating grids and missing CTS
  heat demand in Cochem-Zell and Rhein-Hunsrück-Kreis: rename the outdated
  NUTS3 codes of the CTS heat profiles (DEB16, DEB19) to the current ones
  (DEB1C, DEB1D) and raise if a census cell gets no CTS heat profile.
  Affected datasets: HeatTimeSeries
  `#1597 <https://github.com/openego/eGon-data/issues/1597>`_
* Fix rural heat loads lost by the exact geometry join between heat buses
  and MV grid districts: 59 rural heat buses had no load
  `#1599 <https://github.com/openego/eGon-data/issues/1599>`_


Version 2.0.0 (2025-08-20)
==========================

Added
-----

* Create new scenario status2019
  `#2_powerd-data <https://github.com/openego/powerd-data/issues/2>`_
  `#3_powerd-data <https://github.com/openego/powerd-data/issues/3>`_
  `#4_powerd-data <https://github.com/openego/powerd-data/issues/4>`_
  `#5_powerd-data <https://github.com/openego/powerd-data/issues/5>`_
  `#6_powerd-data <https://github.com/openego/powerd-data/issues/6>`_
  `#7_powerd-data <https://github.com/openego/powerd-data/issues/7>`_
  `#8_powerd-data <https://github.com/openego/powerd-data/issues/8>`_
  `#9_powerd-data <https://github.com/openego/powerd-data/issues/9>`_
  `#11_powerd-data <https://github.com/openego/powerd-data/issues/11>`_
  `#19_powerd-data <https://github.com/openego/powerd-data/issues/19>`_
  `#23_powerd-data <https://github.com/openego/powerd-data/issues/23>`_
  `#25_powerd-data <https://github.com/openego/powerd-data/issues/25>`_
  `#26_powerd-data <https://github.com/openego/powerd-data/issues/26>`_
  `#30_powerd-data <https://github.com/openego/powerd-data/issues/30>`_
  `#31_powerd-data <https://github.com/openego/powerd-data/issues/31>`_
  `#32_powerd-data <https://github.com/openego/powerd-data/issues/32>`_
  `#34_powerd-data <https://github.com/openego/powerd-data/issues/34>`_
  `#38_powerd-data <https://github.com/openego/powerd-data/issues/38>`_
  `#39_powerd-data <https://github.com/openego/powerd-data/issues/39>`_
  `#41_powerd-data <https://github.com/openego/powerd-data/issues/41>`_
  `#46_powerd-data <https://github.com/openego/powerd-data/issues/46>`_
  `#56_powerd-data <https://github.com/openego/powerd-data/issues/56>`_
  `#60_powerd-data <https://github.com/openego/powerd-data/issues/60>`_
  `#99_powerd-data <https://github.com/openego/powerd-data/issues/99>`_
  `#11_powerd-data4 <https://github.com/openego/powerd-data/issues/114>`_
  `#21_powerd-data3 <https://github.com/openego/powerd-data/issues/213>`_
* Make it possible to execute selected scenarios
  `#15_powerd-data <https://github.com/openego/powerd-data/issues/15>`_
* Include H2 grid
  `#254_powerd-data <https://github.com/openego/powerd-data/issues/254>`_
  `#333_powerd-data <https://github.com/openego/powerd-data/issues/333>`_
  `#334_powerd-data <https://github.com/openego/powerd-data/issues/334>`_
  `#336_powerd-data <https://github.com/openego/powerd-data/issues/336>`_
  `#355_powerd-data <https://github.com/openego/powerd-data/issues/355>`_
  `#366_powerd-data <https://github.com/openego/powerd-data/issues/366>`_
* Finish scenario eGon100RE
  `#983 <https://github.com/openego/egon-data/pull/983>`_
  `#713 <https://github.com/openego/egon-data/pull/713>`_
  `#580 <https://github.com/openego/egon-data/pull/580>`_
  `#698 <https://github.com/openego/egon-data/pull/698>`_
  `#274_powerd-data <https://github.com/openego/powerd-data/pull/274>`_
  `#273_powerd-data <https://github.com/openego/powerd-data/pull/273>`_
  `#271_powerd-data <https://github.com/openego/powerd-data/pull/271>`_
  `#268_powerd-data <https://github.com/openego/powerd-data/pull/268>`_
  `#267_powerd-data <https://github.com/openego/powerd-data/pull/267>`_
  `#265_powerd-data <https://github.com/openego/powerd-data/pull/265>`_
  `#264_powerd-data <https://github.com/openego/powerd-data/pull/264>`_
  `#256_powerd-data <https://github.com/openego/powerd-data/pull/256>`_
  `#255_powerd-data <https://github.com/openego/powerd-data/pull/255>`_
  `#254_powerd-data <https://github.com/openego/powerd-data/pull/254>`_
  `#252_powerd-data <https://github.com/openego/powerd-data/pull/252>`_
  `#274_powerd-data <https://github.com/openego/powerd-data/pull/274>`_
  `#245_powerd-data <https://github.com/openego/powerd-data/pull/245>`_
  `#244_powerd-data <https://github.com/openego/powerd-data/pull/244>`_
  `#243_powerd-data <https://github.com/openego/powerd-data/pull/243>`_
  `#241_powerd-data <https://github.com/openego/powerd-data/pull/241>`_
  `#237_powerd-data <https://github.com/openego/powerd-data/pull/237>`_


Changed
-------

* Update Apache Airflow version
  `#36_powerd-data <https://github.com/openego/powerd-data/issues/36>`_
* Python 3.7 is not supported any more
  `#118_powerd-data <https://github.com/openego/powerd-data/issues/118>`_
* update OSM version to 2023
  `#167_powerd-data <https://github.com/openego/powerd-data/issues/167>`_
* update MaStR version to 2023
  `#172_powerd-data <https://github.com/openego/powerd-data/issues/172>`_
* Update data-bundle
  `#315_powerd-data <https://github.com/openego/powerd-data/pull/315>`_


Bug Fixes
---------

* Fix entsoe-py dependency problems
  `#116_powerd-data <https://github.com/openego/powerd-data/issues/116>`_
* Fix lines with resistance = 0
  `#120_powerd-data <https://github.com/openego/powerd-data/issues/120>`_
* Fix uncompatibilities with new Pandas versions >2.0.0
  `#124_powerd-data <https://github.com/openego/powerd-data/issues/124>`_
  `#160_powerd-data <https://github.com/openego/powerd-data/issues/160>`_
* Fix unavailability of demand-regio with a provisional workaround
  `#180_powerd-data <https://github.com/openego/powerd-data/issues/180>`_


Version 1.0.0 (2025-05-15)
==========================

Added
-----

* Include description of the egon-data workflow in our documentation
  `#23 <https://github.com/openego/eGon-data/issues/23>`_
* There's now a wrapper around `subprocess.run` in
  `egon.data.subprocess.run`. This wrapper catches errors better and
  displays better error messages than Python's built-in function. Use
  this wrapper wenn calling other programs in Airflow tasks.
* You can now override the default database configuration using command
  line arguments. Look for the switches starting with ``--database`` in
  ``egon-data --help``. See `PR #159`_ for more details.
* Docker will not be used if there is already a service listening on the
  HOST:PORT combination configured for the database.
* You can now supply values for the command line arguments for
  ``egon-data`` using a configuration file. If the configuration file
  doesn't exist, it will be created by ``egon-data`` on it's first run.
  Note that the configuration file is read from and written to the
  directtory in which ``egon-data`` is started, so it's probably best to
  run ``egon-data`` in a dedicated directory.
  There's also the new function `egon.data.config.settings` which
  returns the current configuration settings. See `PR #159`_ for more
  details.
* You can now use tasks which are not part of a ``Dataset``, i.e. which
  are unversioned, as dependencies of a dataset. See
  `#318 <https://github.com/openego/eGon-data/issues/318>`_ for more
  details.
* You can now force the tasks of a ``Dataset`` to be always executed by
  giving the version of the ``Dataset`` a ``".dev"`` suffix. See
  `#318 <https://github.com/openego/eGon-data/issues/318>`_ for more details.
* OSM data import as done in open_ego
  `#1 <https://github.com/openego/eGon-data/issues/1>`_
  which was updated to the latest long-term data set of the 2021-01-01
  in `#223 <https://github.com/openego/eGon-data/issues/223>`_
* Verwaltungsgebiete data import (vg250) more or less done as in
  open_ego
  `#3 <https://github.com/openego/eGon-data/issues/3>`_
* Zensus population data import
  `#2 <https://github.com/openego/eGon-data/issues/2>`_
* Zensus data import for households, apartments and buildings
  `#91 <https://github.com/openego/eGon-data/issues/91>`_
* DemandRegio data import for annual electricity demands
  `#5 <https://github.com/openego/eGon-data/issues/5>`_
* Download cleaned open-MaStR data from Zenodo
  `#14 <https://github.com/openego/eGon-data/issues/14>`_
* NEP 2021 input data import
  `#45 <https://github.com/openego/eGon-data/issues/45>`_
* Option for running workflow in test mode
  `#112 <https://github.com/openego/eGon-data/issues/112>`_
* Abstraction of hvmv and ehv substations
  `#9 <https://github.com/openego/eGon-data/issues/9>`_
* Filter zensus being inside Germany and assign population to
  municipalities
  `#7 <https://github.com/openego/eGon-data/issues/7>`_
* RE potential areas data import
  `#124 <https://github.com/openego/eGon-data/issues/124>`_
* Heat demand data import
  `#101 <https://github.com/openego/eGon-data/issues/101>`_
* Demographic change integration
  `#47 <https://github.com/openego/eGon-data/issues/47>`_
* Creation of voronoi polygons for hvmv and ehv substations
  `#9 <https://github.com/openego/eGon-data/issues/9>`_
* Add hydro and biomass power plants eGon2035
  `#127 <https://github.com/openego/eGon-data/issues/127>`_
* Creation of the ehv/hv grid model with osmTGmod, see
  `issue #4 <https://github.com/openego/eGon-data/issues/4>`_ and
  `PR #164 <https://github.com/openego/eGon-data/pull/164>`_
* Identification of medium-voltage grid districts
  `#10 <https://github.com/openego/eGon-data/pull/10>`_
* Distribute electrical demands of households to zensus cells
  `#181 <https://github.com/openego/eGon-data/issues/181>`_
* Distribute electrical demands of cts to zensus cells
  `#210 <https://github.com/openego/eGon-data/issues/210>`_
* Include industrial sites' download, import and merge
  `#117 <https://github.com/openego/eGon-data/issues/117>`_
* Integrate scenario table with parameters for each sector
  `#177 <https://github.com/openego/eGon-data/issues/177>`_
* The volume of the docker container for the PostgreSQL database
  is saved in the project directory under `docker/database-data`.
  The current user (`$USER`) is owner of the volume.
  Containers created prior to this change will fail when using the
  changed code. The container needs to be re-created.
  `#228 <https://github.com/openego/eGon-data/issues/228>`_
* Extract landuse areas from OSM
  `#214 <https://github.com/openego/eGon-data/issues/214>`_
* Integrate weather data and renewable feedin timeseries
  `#19 <https://github.com/openego/eGon-data/issues/19>`_
* Create and import district heating areas
  `#162 <https://github.com/openego/eGon-data/issues/162>`_
* Integrate electrical load time series for cts sector
  `#109 <https://github.com/openego/eGon-data/issues/109>`_
* Assign voltage level and bus_id to power plants
  `#15 <https://github.com/openego/eGon-data/issues/15>`_
* Integrate solar rooftop for etrago tables
  `#255 <https://github.com/openego/eGon-data/issues/255>`_
* Integrate gas bus and link tables
  `#198 <https://github.com/openego/eGon-data/issues/198>`_
* Integrate data bundle
  `#272 <https://github.com/openego/eGon-data/issues/272>`_
* Add household electricity demand time series, mapping of
  demand profiles to census cells and aggregated household
  electricity demand time series at MV grid district level
  `#256 <https://github.com/openego/eGon-data/issues/256>`_
* Integrate power-to-gas installation potential links
  `#293 <https://github.com/openego/eGon-data/issues/293>`_
* Integrate distribution of wind onshore and pv ground mounted
  generation
  `#146 <https://github.com/openego/eGon-data/issues/146>`_
* Integrate dynamic line rating potentials
  `#72 <https://github.com/openego/eGon-data/issues/72>`_
* Integrate gas voronoi polygons
  `#308 <https://github.com/openego/eGon-data/issues/308>`_
* Integrate supply strategies for individual and district heating
  `#232 <https://github.com/openego/eGon-data/issues/232>`_
* Integrate gas production
  `#321 <https://github.com/openego/eGon-data/issues/321>`_
* Integrate industrial time series creation
  `#237 <https://github.com/openego/eGon-data/issues/237>`_
* Merge electrical loads per bus and export to etrago tables
  `#328 <https://github.com/openego/eGon-data/issues/328>`_
* Insert industial gas demand
  `#358 <https://github.com/openego/eGon-data/issues/358>`_
* Integrate existing CHP and extdended CHP > 10MW_el
  `#266 <https://github.com/openego/eGon-data/issues/266>`_
* Add random seed to CLI parameters
  `#351 <https://github.com/openego/eGon-data/issues/351>`_
* Extend zensus by a combined table with all cells where
  there's either building, apartment or population data
  `#359 <https://github.com/openego/eGon-data/issues/359>`_
* Include allocation of pumped hydro units
  `#332 <https://github.com/openego/eGon-data/issues/332>`_
* Add example metadata for OSM, VG250 and Zensus VG250.
  Add metadata templates for licences, context and some helper
  functions. Extend docs on how to create metadata for tables.
  `#139 <https://github.com/openego/eGon-data/issues/139>`_
* Integrate DSM potentials for CTS and industry
  `#259 <https://github.com/openego/eGon-data/issues/259>`_
* Assign weather cell id to weather dependant power plants
  `#330 <https://github.com/openego/eGon-data/issues/330>`_
* Distribute wind offshore capacities
  `#329 <https://github.com/openego/eGon-data/issues/329>`_
* Add CH4 storages
  `#405 <https://github.com/openego/eGon-data/issues/405>`_
* Include allocation of conventional (non CHP) power plants
  `#392 <https://github.com/openego/eGon-data/issues/392>`_
* Fill egon-etrago-generators table
  `#485 <https://github.com/openego/eGon-data/issues/485>`_
* Include time-dependent coefficient of performance for heat pumps
  `#532 <https://github.com/openego/eGon-data/issues/532>`_
* Limit number of parallel processes per task
  `#265 <https://github.com/openego/eGon-data/issues/265>`_
* Include biomass CHP plants to eTraGo tables
  `#498 <https://github.com/openego/eGon-data/issues/498>`_
* Include Pypsa default values in table creation
  `#544 <https://github.com/openego/eGon-data/issues/544>`_
* Include PHS in eTraGo tables
  `#333 <https://github.com/openego/eGon-data/issues/333>`_
* Include feedin time series for wind offshore
  `#531 <https://github.com/openego/eGon-data/issues/531>`_
* Include carrier names in eTraGo table
  `#551 <https://github.com/openego/eGon-data/issues/551>`_
* Include hydrogen infrastructure for eGon2035 scenario
  `#474 <https://github.com/openego/eGon-data/issues/474>`_
* Include downloaded pypsa-eur-sec results
  `#138 <https://github.com/openego/eGon-data/issues/138>`_
* Create heat buses for eGon100RE scenario
  `#582 <https://github.com/openego/eGon-data/issues/582>`_
* Filter for DE in gas infrastructure deletion at beginning of
  respective tasks
  `#567 <https://github.com/openego/eGon-data/issues/567>`_
* Insert open cycle gas turbines into eTraGo tables
  `#548 <https://github.com/openego/eGon-data/issues/548>`_
* Preprocess buildings and amenities for LV grids
  `#262 <https://github.com/openego/eGon-data/issues/262>`_
* Assign household profiles to OSM buildings
  `#435 <https://github.com/openego/eGon-data/issues/435>`_
* Add link to meta creator to docs
  `#599 <https://github.com/openego/eGon-data/issues/599>`_
* Add extendable batteries and heat stores
  `#566 <https://github.com/openego/eGon-data/issues/566>`_
* Add efficiency, capital_cost and marginal_cost to gas related data in
  etrago tables
  `#596 <https://github.com/openego/eGon-data/issues/596>`_
* Add wind onshore farms for the eGon100RE scenario
  `#690 <https://github.com/openego/eGon-data/issues/690>`_
* The shared memory under `"/dev/shm"` is now shared between host and
  container. This was done because Docker has a rather tiny default for
  the size of `"/dev/shm"` which caused random problems. Guessing what
  size is correct is also not a good idea, so sharing between host and
  container seems like the best option. This restricts using `egon-data`
  with docker to Linux and MacOS, if the latter has `"/dev/shm"` but
  seems like the best course of action for now. Done via `PR #703`_ and
  hopefully prevents issues `#702`_ and `#267`_ from ever occurring
  again.
* Provide wrapper to catch DB unique violation
  `#514 <https://github.com/openego/eGon-data/issues/514>`_
* Add electric scenario parameters for eGon100RE
  `#699 <https://github.com/openego/eGon-data/issues/699>`_
* Introduce Sanity checks for eGon2035
  `#382 <https://github.com/openego/eGon-data/issues/382>`_
* Add motorized individual travel
  `#553 <https://github.com/openego/eGon-data/issues/553>`_
* Allocating MaStR PV rooftop power plants to OSM and synthetic
  buildings. Desaggregating PV rooftop scenarios to mv grid districts
  and OSM and synthetic buildings.
  `#684 <https://github.com/openego/eGon-data/issues/684>`_
* Add mapping zensus - weather cells
  `#845 <https://github.com/openego/eGon-data/issues/845>`_
* Add pv rooftop plants per mv grid for eGon100RE
  `#861 <https://github.com/openego/eGon-data/issues/861>`_
* Integrated heavy duty transport FCEV
  `#552 <https://github.com/openego/eGon-data/issues/552>`_
* Assign CTS demands to buildings
  `#671 <https://github.com/openego/eGon-data/issues/671>`_
* Add sanity checks for residential electricity loads
  `#902 <https://github.com/openego/eGon-data/issues/902>`_
* Add sanity checks for cts loads
  `#919 <https://github.com/openego/eGon-data/issues/919>`_
* Add distribution of CHP plants for eGon100RE
  `#851 <https://github.com/openego/eGon-data/issues/851>`_
* Add mapping table for all used buildings
  `#962 <https://github.com/openego/eGon-data/issues/962>`_
* Add charging infrastructure for e-mobility
  `#937 <https://github.com/openego/eGon-data/issues/937>`_
* Add zipfile check
  `#969 <https://github.com/openego/eGon-data/issues/969>`_
* Add marginal costs for generators abroad and for carriers nuclear and
  coal
  `#907 <https://github.com/openego/eGon-data/issues/907>`_
* Add wind off shore power plants for eGon100RE
  `#868 <https://github.com/openego/eGon-data/issues/868>`_
* Write simBEV metadata to DB table
  `PR #978 <https://github.com/openego/eGon-data/pull/978>`_
* Add voltage level for electricity building loads
  `#955 <https://github.com/openego/eGon-data/issues/955>`_
* Add desaggregation of pv home batteries onto buildings
  `#988 <https://github.com/openego/eGon-data/issues/988>`_
* Desaggregation of DSM time series onto CTS consumers per bus id and
  individual indutry consumers.
  `#1048 <https://github.com/openego/eGon-data/issues/1048>`_
* Add load areas
  `#1014 <https://github.com/openego/eGon-data/issues/1014>`_
* Add new MaStR dataset
  `#1051 <https://github.com/openego/eGon-data/issues/1051>`_
* Heat pump desaggregation to buildings
  `PR #903 <https://github.com/openego/eGon-data/pull/903>`_
* Add low flex scenario 'eGon2035_lowflex'
  `#822 <https://github.com/openego/eGon-data/issues/822>`_
* Add Status2023 update heat demand
  `#199 <https://github.com/openego/powerd-data/pull/199>`_
* Add status2023 electrical neighbours
  `#182 <https://github.com/openego/powerd-data/pull/182>`_
* Add Status2023 to gas nodes
  `#205 <https://github.com/openego/powerd-data/pull/205>`_
* Update osm for status2023
  `#169 <https://github.com/openego/powerd-data/pull/169>`_
* Add wrapped_partial to dynamise task generation
  `#207 <https://github.com/openego/powerd-data/pull/207>`_
* Add MaStR geocoding and handling of conventional generators
  `#1095 <https://github.com/openego/eGon-data/issues/1095>`_
* Improve building household load assignment
  `#350 <https://github.com/openego/powerd-data/issues/350>`_
* Add CLI option to prefix DAG name in Airflow config
  `#1252 <https://github.com/openego/eGon-data/pull/1252>`_

.. _PR #159: https://github.com/openego/eGon-data/pull/159
.. _PR #703: https://github.com/openego/eGon-data/pull/703
.. _#702: https://github.com/openego/eGon-data/issues/702
.. _#267: https://github.com/openego/eGon-data/issues/267


Changed
-------

* Adapt structure of the documentation to project specific requirements
  `#20 <https://github.com/openego/eGon-data/issues/20>`_
* Switch from Travis to GitHub actions for CI jobs
  `#92 <https://github.com/openego/eGon-data/issues/92>`_
* Rename columns to id and zensus_population_id in zensus tables
  `#140 <https://github.com/openego/eGon-data/issues/140>`_
* Revise docs CONTRIBUTING section and in particular PR guidelines
  `#88 <https://github.com/openego/eGon-data/issues/88>`_ and
  `#145 <https://github.com/openego/eGon-data/issues/145>`_
* Drop support for Python3.6
  `#148 <https://github.com/openego/eGon-data/issues/148>`_
* Improve selection of zensus data in test mode
  `#151 <https://github.com/openego/eGon-data/issues/151>`_
* Delete tables before re-creation and data insertation
  `#166 <https://github.com/openego/eGon-data/issues/166>`_
* Adjust residential heat demand in unpopulated zenus cells
  `#167 <https://github.com/openego/eGon-data/issues/167>`_
* Introduce mapping between VG250 municipalities and census cells
  `#165 <https://github.com/openego/eGon-data/issues/165>`_
* Delete tables if they exist before re-creation and data insertation
  `#166 <https://github.com/openego/eGon-data/issues/166>`_
* Add gdal to pre-requisites
  `#185 <https://github.com/openego/eGon-data/issues/185>`_
* Update task zensus-inside-germany
  `#196 <https://github.com/openego/eGon-data/issues/196>`_
* Update installation of demandregio's disaggregator
  `#202 <https://github.com/openego/eGon-data/issues/202>`_
* Update etrago tables
  `#243 <https://github.com/openego/eGon-data/issues/243>`_ and
  `#285 <https://github.com/openego/eGon-data/issues/285>`_
* Migrate VG250 to datasets
  `#283 <https://github.com/openego/eGon-data/issues/283>`_
* Allow configuring the airflow port
  `#281 <https://github.com/openego/eGon-data/issues/281>`_
* Migrate mastr, mv_grid_districts and re_potential_areas to datasets
  `#297 <https://github.com/openego/eGon-data/issues/297>`_
* Migrate industrial sites to datasets
  `#237 <https://github.com/openego/eGon-data/issues/237>`_
* Rename etrago tables from e.g. egon_pf_hv_bus to egon_etrago bus etc.
  `#334 <https://github.com/openego/eGon-data/issues/334>`_
* Move functions used by multiple datasets
  `#323 <https://github.com/openego/eGon-data/issues/323>`_
* Migrate scenario tables to datasets
  `#309 <https://github.com/openego/eGon-data/issues/309>`_
* Migrate weather data and power plants to datasets
  `#314 <https://github.com/openego/eGon-data/issues/314>`_
* Create and fill table for CTS electricity demand per bus
  `#326 <https://github.com/openego/eGon-data/issues/326>`_
* Migrate osmTGmod to datasets
  `#305 <https://github.com/openego/eGon-data/issues/305>`_
* Filter osm landuse areas, rename industrial sites tables and update
  load curve function
  `#378 <https://github.com/openego/eGon-data/issues/378>`_
* Remove version columns from eTraGo tables and related code
  `#384 <https://github.com/openego/eGon-data/issues/384>`_
* Remove country column from scenario capacities table
  `#391 <https://github.com/openego/eGon-data/issues/391>`_
* Update version of zenodo download
  `#397 <https://github.com/openego/eGon-data/issues/397>`_
* Rename columns gid to id
  `#169 <https://github.com/openego/eGon-data/issues/169>`_
* Remove upper version limit of pandas
  `#383 <https://github.com/openego/eGon-data/issues/383>`_
* Use random seed from CLI parameters for CHP and society prognosis
  functions
  `#351 <https://github.com/openego/eGon-data/issues/351>`_
* Changed demand.egon_schmidt_industrial_sites - table and merged table
  (industrial_sites)
  `#423 <https://github.com/openego/eGon-data/issues/423>`_
* Replace 'gas' carrier with 'CH4' and 'H2' carriers
  `#436 <https://github.com/openego/eGon-data/issues/436>`_
* Adjust file path for industrial sites import
  `#418 <https://github.com/openego/eGon-data/issues/418>`_
* Rename columns subst_id to bus_id
  `#335 <https://github.com/openego/eGon-data/issues/335>`_
* Apply black and isort for all python scripts
  `#463 <https://github.com/openego/eGon-data/issues/463>`_
* Update deposit id for zenodo download
  `#498 <https://github.com/openego/eGon-data/issues/498>`_
* Add to etrago.setug.py the busmap table
  `#484 <https://github.com/openego/eGon-data/issues/484>`_
* Migrate dlr script to datasets
  `#508 <https://github.com/openego/eGon-data/issues/508>`_
* Migrate loadarea scripts to datasets
  `#525 <https://github.com/openego/eGon-data/issues/525>`_
* Migrate plot.py to dataset of district heating areas
  `#527 <https://github.com/openego/eGon-data/issues/527>`_
* Migrate substation scripts to datasets
  `#304 <https://github.com/openego/eGon-data/issues/304>`_
* Update deposit_id for zenodo download
  `#540 <https://github.com/openego/eGon-data/issues/540>`_
* Add household demand profiles to etrago table
  `#381 <https://github.com/openego/eGon-data/issues/381>`_
* Migrate zensus scripts to datasets
  `#422 <https://github.com/openego/eGon-data/issues/422>`_
* Add information on plz, city and federal state to data on mastr
  without chp
  `#425 <https://github.com/openego/eGon-data/issues/425>`_
* Assign residential heat demands to osm buildings
  `#557 <https://github.com/openego/eGon-data/issues/557>`_
* Add foreign gas buses and adjust cross bording pipelines
  `#545 <https://github.com/openego/eGon-data/issues/545>`_
* Integrate fuel and CO2 costs for eGon2035 to scenario parameters
  `#549 <https://github.com/openego/eGon-data/issues/549>`_
* Aggregate generators and stores for CH4
  `#629 <https://github.com/openego/eGon-data/issues/629>`_
* Fill missing household data for populated cells
  `#431 <https://github.com/openego/eGon-data/issues/431>`_
* Fix RE potential areas outside of Germany by updating
  the dataset. Import files from data bundle.
  `#592 <https://github.com/openego/eGon-data/issues/592>`_
  `#595 <https://github.com/openego/eGon-data/issues/595>`_
* Add DC lines from Germany to Sweden and Denmark
  `#611 <https://github.com/openego/eGon-data/issues/611>`_
* H2 demand is met from the H2_grid buses. In Addtion, it can be met
  from the H2_saltcavern buses if a proximity criterion is fulfilled
  `#620 <https://github.com/openego/eGon-data/issues/620>`_
* Create H2 pipeline infrastructure for eGon100RE
  `#638 <https://github.com/openego/eGon-data/issues/638>`_
* Change refinement method for households types
  `#651 <https://github.com/openego/eGon-data/issues/#651>`_
* H2 feed in links are changed to non extendable
  `#653 <https://github.com/openego/eGon-data/issues/653>`_
* Remove the '_fixed' suffix
  `#628 <https://github.com/openego/eGon-data/issues/628>`_
* Fill table demand.egon_demandregio_zensus_electricity after profile
  allocation
  `#586 <https://github.com/openego/eGon-data/issues/586>`_
* Change method of building assignment
  `#663 <https://github.com/openego/eGon-data/issues/663>`_
* Create new OSM residential building table
  `#587 <https://github.com/openego/eGon-data/issues/587>`_
* Move python-operators out of pipeline
  `#644 <https://github.com/openego/eGon-data/issues/644>`_
* Add annualized investment costs to eTraGo tables
  `#672 <https://github.com/openego/eGon-data/issues/672>`_
* Improve modelling of NG and biomethane production
  `#678 <https://github.com/openego/eGon-data/issues/678>`_
* Unify carrier names for both scenarios
  `#575 <https://github.com/openego/eGon-data/issues/575>`_
* Add automatic filtering of gas data: Pipelines of length zero and gas
  buses isolated of the grid are deleted.
  `#590 <https://github.com/openego/eGon-data/issues/590>`_
* Add gas data in neighbouring countries
  `#727 <https://github.com/openego/eGon-data/issues/727>`_
* Aggregate DSM components per substation
  `#661 <https://github.com/openego/eGon-data/issues/661>`_
* Aggregate NUTS3 industrial loads for CH4 and H2
  `#452 <https://github.com/openego/eGon-data/issues/452>`_
* Update OSM dataset from 2021-02-02 to 2022-01-01
  `#486 <https://github.com/openego/eGon-data/issues/486>`_
* Update deposit id to access v0.6 of the zenodo repository
  `#627 <https://github.com/openego/eGon-data/issues/627>`_
* Include electricity storages for eGon100RE scenario
  `#581 <https://github.com/openego/eGon-data/issues/581>`_
* Update deposit id to access v0.7 of the zenodo repository
  `#736 <https://github.com/openego/eGon-data/issues/736>`_
* Include simplified restrictions for H2 feed-in into CH4 grid
  `#790 <https://github.com/openego/eGon-data/issues/790>`_
* Update hh electricity profiles
  `#735 <https://github.com/openego/eGon-data/issues/735>`_
* Improve CH4 stores and productions aggregation by removing dedicated
  task
  `#775 <https://github.com/openego/eGon-data/pull/775>`_
* Add CH4 stores in Germany for eGon100RE
  `#779 <https://github.com/openego/eGon-data/issues/779>`_
* Assigment of H2 and CH4 capacitites for pipelines in eGon100RE
  `#686 <https://github.com/openego/eGon-data/issues/686>`_
* Update deposit id to access v0.8 of the zenodo repository
  `#760 <https://github.com/openego/eGon-data/issues/760>`_
* Add primary key to table openstreetmap.osm_ways_with_segments
  `#787 <https://github.com/openego/eGon-data/issues/787>`_
* Update pypsa-eur-sec fork and store national demand time series
  `#402 <https://github.com/openego/eGon-data/issues/402>`_
* Move and merge the two assign_gas_bus_id functions to a central place
  `#797 <https://github.com/openego/eGon-data/issues/797>`_
* Add coordinates to non AC buses abroad in eGon100RE
  `#803 <https://github.com/openego/eGon-data/issues/803>`_
* Integrate additional industrial electricity demands for eGon100RE
  `#817 <https://github.com/openego/eGon-data/issues/817>`_
* Set non extendable gas components from p-e-s as so for eGon100RE
  `#877 <https://github.com/openego/eGon-data/issues/877>`_
* Integrate new data bundle using zenodo sandbox
  `#866 <https://github.com/openego/eGon-data/issues/866>`_
* Add noflex scenario for motorized individual travel
  `#821 <https://github.com/openego/eGon-data/issues/821>`_
* Allocate PV home batteries to mv grid districts
  `#749 <https://github.com/openego/eGon-data/issues/749>`_
* Add sanity checks for motorized individual travel
  `#820 <https://github.com/openego/eGon-data/issues/820>`_
* Parallelize sanity checks
  `#882 <https://github.com/openego/eGon-data/issues/882>`_
* Insert crossboarding gas pipeline with Germany in eGon100RE
  `#881 <https://github.com/openego/eGon-data/issues/881>`_
* Harmonize H2 carrier names in eGon100RE
  `#929 <https://github.com/openego/eGon-data/issues/929>`_
* Rename noflex to lowflex scenario for motorized individual travel
  `#921 <https://github.com/openego/eGon-data/issues/921>`_
* Update creation of heat demand timeseries
  `#857 <https://github.com/openego/eGon-data/issues/857>`_
  `#856 <https://github.com/openego/eGon-data/issues/856>`_
* Overwrite retrofitted_CH4pipeline-to-H2pipeline_share with pes result
  `#933 <https://github.com/openego/eGon-data/issues/933>`_
* Adjust H2 industry profiles abroad for eGon2035
  `#940 <https://github.com/openego/eGon-data/issues/940>`_
* Introduce carrier name 'others'
  `#819 <https://github.com/openego/eGon-data/issues/819>`_
* Add rural heat pumps per medium voltage grid district
  `#987 <https://github.com/openego/eGon-data/issues/987>`_
* Add eGon2021 scenario to demandregio dataset
  `#1035 <https://github.com/openego/eGon-data/issues/1035>`_
* Update MaStR dataset
  `#519 <https://github.com/openego/eGon-data/issues/519>`_
* Add missing VOM costs for heat sector components
  `#942 <https://github.com/openego/eGon-data/issues/942>`_
* Add sanity checks for gas sector in eGon2035
  `#864 <https://github.com/openego/eGon-data/issues/864>`_
* Desaggregate industry demands to OSM areas and industrial sites
  `#1001 <https://github.com/openego/eGon-data/issues/1001>`_
* Add gas generator in Norway
  `#1074 <https://github.com/openego/eGon-data/issues/1074>`_
* SQLAlchemy `engine` objects created via :code:`egon.data.db.engine`
  are now cached on a per process basis, so only one `engine` is ever
  created for a single process. This fixes issue `#799`_.
* Insert rural heat per supply technology
  `#1026 <https://github.com/openego/eGon-data/issues/1026>`_
* Insert lifetime for components from p-e-s in eGon100RE
  `#1073 <https://github.com/openego/eGon-data/issues/1073>`_
* Change hgv data source to use database
  `#1086 <https://github.com/openego/eGon-data/issues/1086>`_
* Rename eMob MIT carrier names (use underscores)
  `#1105 <https://github.com/openego/eGon-data/issues/1105>`_
* Change desposit ID for data_bundle download from zenodo sandbox
  `#1110 <https://github.com/openego/eGon-data/issues/1110>`_
* Use MaStR geocoding results for pv rooftop to buildings mapping workflow
  `#1095 <https://github.com/openego/eGon-data/issues/1095>`_
* Add eMob MIT for SQ2023 scenario
  `#176 <https://github.com/openego/powerd-data/issues/176>`_

.. _#799: https://github.com/openego/eGon-data/issues/799


Bug Fixes
---------

* Some dependencies have their upper versions restricted now. This is
  mostly due to us not yet supporting Airflow 2.0 which means that it
  will no longer work with certain packages, but we also won't get and
  upper version limit for those from Airflow because version 1.X is
  unlikely to to get an update. So we had to make some implicit
  dependencies explicit in order to give them them upper version limits.
  Done via `PR #692`_ in order to fix issues `#343`_, `#556`_, `#641`_
  and `#669`_.
* Heat demand data import
  `#157 <https://github.com/openego/eGon-data/issues/157>`_
* Substation sequence
  `#171 <https://github.com/openego/eGon-data/issues/171>`_
* Adjust names of demandregios nuts3 regions according to nuts version
  2016
  `#201 <https://github.com/openego/eGon-data/issues/201>`_
* Delete zensus buildings, apartments and households in unpopulated
  cells
  `#202 <https://github.com/openego/eGon-data/issues/202>`_
* Fix input table of electrical-demands-zensus
  `#217 <https://github.com/openego/eGon-data/issues/217>`_
* Import heat demand raster files successively to fix import for
  dataset==Everything
  `#204 <https://github.com/openego/eGon-data/issues/204>`_
* Replace wrong table name in SQL function used in substation extraction
  `#236 <https://github.com/openego/eGon-data/issues/236>`_
* Fix osmtgmod for osm data from 2021 by updating substation in
  Garenfeld and set srid
  `#241 <https://github.com/openego/eGon-data/issues/241>`_
  `#258 <https://github.com/openego/eGon-data/issues/258>`_
* Adjust format of voltage levels in hvmv substation
  `#248 <https://github.com/openego/eGon-data/issues/248>`_
* Change order of osmtgmod tasks
  `#253 <https://github.com/openego/eGon-data/issues/253>`_
* Fix missing municipalities
  `#279 <https://github.com/openego/eGon-data/issues/279>`_
* Fix import of hydro power plants
  `#270 <https://github.com/openego/eGon-data/issues/270>`_
* Fix path to osm-file for osmtgmod_osm_import
  `#258 <https://github.com/openego/eGon-data/issues/258>`_
* Fix conflicting docker containers by setting a project name
  `#289 <https://github.com/openego/eGon-data/issues/289>`_
* Update task insert-nep-data for pandas version 1.3.0
  `#322 <https://github.com/openego/eGon-data/issues/322>`_
* Fix versioning conflict with mv_grid_districts
  `#340 <https://github.com/openego/eGon-data/issues/340>`_
* Set current working directory as java's temp dir when executing
  osmosis
  `#344 <https://github.com/openego/eGon-data/issues/344>`_
* Fix border gas voronoi polygons which had no bus_id
  `#362 <https://github.com/openego/eGon-data/issues/362>`_
* Add dependency from WeatherData to Vg250
  `#387 <https://github.com/openego/eGon-data/issues/387>`_
* Fix unnecessary columns in normal mode for inserting the gas
  production
  `#390 <https://github.com/openego/eGon-data/issues/390>`_
* Add xlrd and openpyxl to installation setup
  `#400 <https://github.com/openego/eGon-data/issues/400>`_
* Store files of OSM, zensus and VG250 in working dir
  `#341 <https://github.com/openego/eGon-data/issues/341>`_
* Remove hard-coded slashes in file paths to ensure Windows
  compatibility
  `#398 <https://github.com/openego/eGon-data/issues/398>`_
* Add missing dependency in pipeline.py
  `#412 <https://github.com/openego/eGon-data/issues/412>`_
* Add prefix egon to MV grid district tables
  `#349 <https://github.com/openego/eGon-data/issues/349>`_
* Bump MV grid district version no
  `#432 <https://github.com/openego/eGon-data/issues/432>`_
* Add curl to prerequisites in the docs
  `#440 <https://github.com/openego/eGon-data/issues/440>`_
* Replace NAN by 0 to avoid empty p_set column in DB
  `#414 <https://github.com/openego/eGon-data/issues/414>`_
* Exchange bus 0 and bus 1 in Power-to-H2 links
  `#458 <https://github.com/openego/eGon-data/issues/458>`_
* Fix missing cts demands for eGon2035
  `#511 <https://github.com/openego/eGon-data/issues/511>`_
* Add `data_bundle` to `industrial_sites` task dependencies
  `#468 <https://github.com/openego/eGon-data/issues/468>`_
* Lift `geopandas` minimum requirement to `0.10.0`
  `#504 <https://github.com/openego/eGon-data/issues/504>`_
* Use inbuilt `datetime` package instead of `pandas.datetime`
  `#516 <https://github.com/openego/eGon-data/issues/516>`_
* Add missing 'sign' for CH4 and H2 loads
  `#538 <https://github.com/openego/eGon-data/issues/538>`_
* Delete only AC loads for eTraGo in electricity_demand_etrago
  `#535 <https://github.com/openego/eGon-data/issues/535>`_
* Filter target values by scenario name
  `#570 <https://github.com/openego/eGon-data/issues/570>`_
* Reduce number of timesteps of hh electricity demand profiles to 8760
  `#593 <https://github.com/openego/eGon-data/issues/593>`_
* Fix assignemnt of heat demand profiles at German borders
  `#585 <https://github.com/openego/eGon-data/issues/585>`_
* Change source for H2 steel tank storage to Danish Energy Agency
  `#605 <https://github.com/openego/eGon-data/issues/605>`_
* Change carrier name from 'pv' to 'solar' in eTraGo_generators
  `#617 <https://github.com/openego/eGon-data/issues/617>`_
* Assign "carrier" to transmission lines with no value in
  grid.egon_etrago_line
  `#625 <https://github.com/openego/eGon-data/issues/625>`_
* Fix deleting from eTraGo tables
  `#613 <https://github.com/openego/eGon-data/issues/613>`_
* Fix positions of the foreign gas buses
  `#618 <https://github.com/openego/eGon-data/issues/618>`_
* Create and fill transfer_busses table in substation-dataset
  `#610 <https://github.com/openego/eGon-data/issues/610>`_
* H2 steel tanks are removed again from saltcavern storage
  `#621 <https://github.com/openego/eGon-data/issues/621>`_
* Timeseries not deleted from grid.etrago_generator_timeseries
  `#645 <https://github.com/openego/eGon-data/issues/645>`_
* Fix function to get scaled hh profiles
  `#674 <https://github.com/openego/eGon-data/issues/674>`_
* Change order of pypsa-eur-sec and scenario-capacities
  `#589 <https://github.com/openego/eGon-data/issues/589>`_
* Fix gas storages capacities
  `#676 <https://github.com/openego/eGon-data/issues/676>`_
* Distribute rural heat supply to residetntial and service demands
  `#679 <https://github.com/openego/eGon-data/issues/679>`_
* Fix time series creation for pv rooftop
  `#688 <https://github.com/openego/eGon-data/issues/688>`_
* Fix extraction of buildings without amenities
  `#693 <https://github.com/openego/eGon-data/issues/693>`_
* Assign DLR capacities to every transmission line
  `#683 <https://github.com/openego/eGon-data/issues/683>`_
* Fix solar ground mounted total installed capacity
  `#695 <https://github.com/openego/eGon-data/issues/695>`_
* Fix twisted number error residential demand
  `#704 <https://github.com/openego/eGon-data/issues/704>`_
* Fix industrial H2 and CH4 demand for eGon100RE scenario
  `#687 <https://github.com/openego/eGon-data/issues/687>`_
* Clean up `"pipeline.py"`
  `#562 <https://github.com/openego/eGon-data/issues/562>`_
* Assign timeseries data to crossborder generators ego2035
  `#724 <https://github.com/openego/eGon-data/issues/724>`_
* Add missing dataset dependencies in "pipeline.py"
  `#725 <https://github.com/openego/eGon-data/issues/725>`_
* Fix assignemnt of impedances (x) to etrago tables
  `#710 <https://github.com/openego/eGon-data/issues/710>`_
* Fix country_code attribution of two gas buses
  `#744 <https://github.com/openego/eGon-data/issues/744>`_
* Fix voronoi assignemnt for enclaves
  `#734 <https://github.com/openego/eGon-data/issues/734>`_
* Set lengths of non-pipeline links to 0
  `#741 <https://github.com/openego/eGon-data/issues/741>`_
* Change table name from :code:`boundaries.saltstructures_inspee` to
  :code:`boundaries.inspee_saltstructures`
  `#746 <https://github.com/openego/eGon-data/issues/746>`_
* Add missing marginal costs for conventional generators in Germany
  `#722 <https://github.com/openego/eGon-data/issues/722>`_
* Fix carrier name for solar ground mounted in scenario parameters
  `#752 <https://github.com/openego/eGon-data/issues/752>`_
* Create rural_heat buses only for mv grid districts with heat load
  `#708 <https://github.com/openego/eGon-data/issues/708>`_
* Solve problem while creating generators series data egon2035
  `#758 <https://github.com/openego/eGon-data/issues/758>`_
* Correct wrong carrier name when assigning marginal costs
  `#766 <https://github.com/openego/eGon-data/issues/766>`_
* Use db.next_etrago_id in dsm and pv_rooftop dataset
  `#748 <https://github.com/openego/eGon-data/issues/748>`_
* Add missing dependency to heat_etrago
  `#771 <https://github.com/openego/eGon-data/issues/771>`_
* Fix country code of gas pipeline DE-AT
  `#813 <https://github.com/openego/eGon-data/issues/813>`_
* Fix distribution of resistive heaters in district heating grids
  `#783 <https://github.com/openego/eGon-data/issues/783>`_
* Fix missing reservoir and run_of_river power plants in eTraGo tables,
  Modify fill_etrago_gen to also group generators from eGon100RE,
  Use db.next_etrago_id in fill_etrago_gen
  `#798 <https://github.com/openego/eGon-data/issues/798>`_
  `#776 <https://github.com/openego/eGon-data/issues/776>`_
* Fix model load timeseries in motorized individual travel
  `#830 <https://github.com/openego/eGon-data/issues/830>`_
* Fix gas costs
  `#847 <https://github.com/openego/eGon-data/issues/847>`_
* Add imports that have been wrongly deleted
  `#849 <https://github.com/openego/eGon-data/issues/849>`_
* Fix final demand of heat demand timeseries
  `#781 <https://github.com/openego/eGon-data/issues/781>`_
* Add extendable batteries only to buses at substations
  `#852 <https://github.com/openego/eGon-data/issues/852>`_
* Move class definition for grid.egon_gas_voronoi out of etrago_setup
  `#888 <https://github.com/openego/eGon-data/issues/888>`_
* Temporarily set upper version limit for pandas
  `#829 <https://github.com/openego/eGon-data/issues/829>`_
* Change industrial gas load modelling
  `#871 <https://github.com/openego/eGon-data/issues/871>`_
* Delete eMob MIT data from eTraGo tables on init
  `#878 <https://github.com/openego/eGon-data/issues/878>`_
* Fix model id issues in DSM potentials for CTS and industry
  `#901 <https://github.com/openego/eGon-data/issues/901>`_
* Drop isolated buses and tranformers in eHV grid
  `#874 <https://github.com/openego/eGon-data/issues/874>`_
* Model gas turbines always as links
  `#914 <https://github.com/openego/eGon-data/issues/914>`_
* Drop era5 weather cell table using cascade
  `#909 <https://github.com/openego/eGon-data/issues/909>`_
* Remove drop of p_set and q_set for loads without timeserie
  `#971 <https://github.com/openego/eGon-data/issues/971>`_
* Delete gas bus with wrong country code
  `#958 <https://github.com/openego/eGon-data/issues/958>`_
* Overwrite capacities for conventional power plants with data from nep
  list
  `#403 <https://github.com/openego/eGon-data/issues/403>`_
* Make gas grid links bidirectional
  `#1021 <https://github.com/openego/eGon-data/issues/1021>`_
* Correct gas technology costs for eGon100RE
  `#984 <https://github.com/openego/eGon-data/issues/984>`_
* Adjust p_nom and marginal cost for OCGT in eGon2035
  `#863 <https://github.com/openego/eGon-data/issues/863>`_
* Mismatch of building bus_ids from cts_heat_demand_building_share
  and mapping table
  `#989 <https://github.com/openego/eGon-data/issues/989>`_
* Fix zensus weather cells mapping
  `#1031 <https://github.com/openego/eGon-data/issues/1031>`_
* Fix solar rooftop in test mode
  `#1055 <https://github.com/openego/eGon-data/issues/1055>`_
* Add missing filter for scenario name in chp expansion
  `#1015 <https://github.com/openego/eGon-data/issues/1015>`_
* Fix installed capacity per individual heat pump
  `#1058 <https://github.com/openego/eGon-data/issues/1058>`_
* Add missing gas turbines abroad
  `#1079 <https://github.com/openego/eGon-data/issues/1079>`_
* Fix gas generators abroad (marginal cost and e_nom_max)
  `#1075 <https://github.com/openego/eGon-data/issues/1075>`_
* Fix gas pipelines isolated of the German grid
  `#1081 <https://github.com/openego/eGon-data/issues/1081>`_
* Fix aggregation of DSM-components
  `#1069 <https://github.com/openego/eGon-data/issues/1069>`_
* Fix URL of TYNDP scenario dataset
* Automatically generated tasks now get unique :code:`task_id`\s.
  Fixes issue `#985`_ via PR `#986`_.
* Adjust capcities of German CH4 stores
  `#1096 <https://github.com/openego/eGon-data/issues/1096>`_
* Fix faulty DSM time series
  `#1088 <https://github.com/openego/eGon-data/issues/1088>`_
* Set upper limit on commissioning date for units from MaStR
  dataset
  `#1098 <https://github.com/openego/eGon-data/issues/1098>`_
* Fix conversion factor for CH4 loads abroad in eGon2035
  `#1104 <https://github.com/openego/eGon-data/issues/1104>`_
* Change structure of documentation in rtd
  `#1126 <https://github.com/openego/eGon-data/issues/1126>`_
* Fix URL of eGon data-bundle dataset
  `#1154 <https://github.com/openego/eGon-data/issues/1154>`_
* Fix URLs of MaStR datasets
* Fix CRS in ERA5 transformation
  `#1159 <https://github.com/openego/eGon-data/issues/1159>`_
* Fix depricated python-operator import
  `#183 <https://github.com/openego/powerd-data/issues/183>`_
* Fix incorrect YAML serialization of the --scenarios CLI
  parameter that caused broken DAGs in the pipeline.
  `#343_powerd-data <https://github.com/openego/powerd-data/issues/343>`_
* Fix hard coded scenario name in CTS building generation
  `#1180 <https://github.com/openego/eGon-data/issues/1180>`_
* Update postgresql version but assure compatibility with osmosis
  `#1185 <https://github.com/openego/eGon-data/issues/1185>`_
* Fix Zensus population download
  `#1187 <https://github.com/openego/eGon-data/issues/1187>`_
* Fix DsmPotential dependency errors
  `#1157 <https://github.com/openego/eGon-data/issues/1157>`_
* Fix incorrect handling of `--scenarios` CLI option by converting tuple to list
  `#1192 <https://github.com/openego/eGon-data/issues/1192>`_
* Fix household profile allocation to buildings
  `#1190 <https://github.com/openego/eGon-data/issues/1190>`_


.. _PR #692: https://github.com/openego/eGon-data/pull/692
.. _#343: https://github.com/openego/eGon-data/issues/343
.. _#556: https://github.com/openego/eGon-data/issues/556
.. _#641: https://github.com/openego/eGon-data/issues/641
.. _#669: https://github.com/openego/eGon-data/issues/669
.. _#985: https://github.com/openego/eGon-data/issues/985
.. _#986: https://github.com/openego/eGon-data/pull/986
