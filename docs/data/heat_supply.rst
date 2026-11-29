Heat demand of residential as well as commercial, trade and service (CTS) buildings can be supplied by different technologies and carriers. Within the data model creation, capacities of supply technologies are assigned to specific locations and their demands. The hourly dispatch of heat supply is not part of the data model, but a result of the grid optimization tools.

In general, heat supply can be divided into three categories which include specific technologies: residential and CTS buildings in a district heating area, buildings supplied by individual heat pumps, and buildings supplied by conventional gas boilers. The shares of these categories are taken from external sources for each scenario.

.. list-table:: Heat demands of different supply categories
   :widths: 20 20 20 20
   :header-rows: 1

   * -
     - District heating
     - Individual heat pumps
     - Individual gas boilers

   * - eGon2035
     - 69 TWh
     - 27.24 TWh
     - 390.78 TWh

reGon2037 and reGon2045 use the same methodology as eGon2035 for district heating.
Their individual heating is based on technology shares instead of a heat pump
capacity target (see :ref:`indiv-heating-shares`).

The following subsections describe the heat supply methodology for each category.

.. _district-heating:

District heating
+++++++++++++++++

First, district heating areas are defined for each scenario based on existing district heating areas and an overall district heating share per scenario. To reduce the model complexity, district heating areas are defined per Census cell, either all buildings within a cell are supplied by district heat or none. The first step of the extraction of district heating areas is the identification of Census cells that are currently supplied by district heating. This uses the ``apartment`` dataset of Census, attribute ``HEIZTYP``: per cell, the number of dwellings whose predominant heating type is district heat is divided by the number of dwellings with any heating type. All Census cells where that share reaches 30% are defined as cells inside a district heating area; for status quo scenarios the threshold is raised to 60%, so that the existing district heating grids are not assigned too much demand.
The identified cells are then summarized by combining cells that have a maximum distance of 500m.

Second, additional Census cells are assigned to district heating areas considering the heat demand density. Assuming that new district heating grids are more likely in cells with high demand, the remaining Census cells outside of a district heating grid are sorted by their demands. Until the pre-defined national district heating demand is met, cells from that list are assigned to district heating areas. This can also result in new district heating grids which cover only a few Census cells.

To avoid unrealistic large district heating grids in areas with many cities close to each other (e.g. the Ruhr Area), district heating areas with an annual demand > 4 TWh are split by NUTS3 boundaries.

The implementation of the district heating area demarcation is done in :py:class:`DistrictHeatingAreas <egon.data.datasets.district_heating_areas.DistrictHeatingAreas>`, the resulting data is stored in the tables :py:class:`demand.egon_map_zensus_district_heating_areas <egon.data.datasets.district_heating_areas.MapZensusDistrictHeatingAreas>` and  :py:class:`demand.egon_district_heating_areas <egon.data.datasets.district_heating_areas.EgonDistrictHeatingAreas>`.
The resulting district heating grids for the scenario eGon2035 are visualized in figure :ref:`district-heating-areas`, which also includes a zoom on the district heating grid in Berlin.

.. figure:: /images/district_heating_areas.png
  :name: district-heating-areas
  :width: 800

  Defined district heating grids in scenario ``eGon2035``

The national capacities for each supply technology are taken from the Grid Development Plan (GDP) for the scenarios ``eGon2035``, ``reGon2037`` and ``reGon2045``. The distribution of the capacities to district heating grids is done similarly based on [FfE2017]_, which is also used in the GDP. The basic idea of this method is to use a cascade of heat supply technologies until the heat demand can be covered.

#. Combined heat and power (CHP) plants are assigned to nearby district heating grids first. Their location and thermal capacities are from Marktstammdatenregister [MaStR]_. To identify district heating grids that need additional suppliers, the remaining annual heat demand is calculated using the thermal capacities of the CHP plants and assumed full load hours.

#. Large district heating grids with an annual demand that is higher than 96GWh can be supplied by geothermal plants, in case of an intersection of geothermal potential areas and the district heating grid.  Smaller district heating grids can be supplied by solar thermal power plants. The national capacities are distributed proportionally to the remaining heat demands. After assigning these plants, the remaining heat demands are reduced by the thermal output and assumed full load hours.

#. Next, the national capacities for central heat pumps and resistive heaters are
   distributed to all district heating areas proportionally to their remaining demands.
   Heat pumps are modeled with a time-dependent coefficient of performance (COP) depending on the temperature data.
   The COP is determined in function
   :py:func:`heat_pump_cop <egon.data.datasets.renewable_feedin.heat_pump_cop>`
   as part of the
   :py:class:`RenewableFeedin <egon.data.datasets.renewable_feedin.RenewableFeedin>`
   dataset and written to database table
   :py:class:`supply.egon_era5_renewable_feedin <egon.data.datasets.era5.EgonRenewableFeedIn>`.

#. In the last step, gas boilers are assigned to every district heating grid regardless of the remaining demand. In the optimization, this can be used as a fall-back option to not run into infeasibilities.

The distribution of CHP plants for different carriers is shown in figure :ref:`chp-plants`.

.. figure:: /images/combined_heat_and_power_plants.png
  :name: chp-plants
  :width: 400

  Spatial distribution of CHP plants in scenario ``eGon2035``

.. _dec-heat-pumps-ref:

Individual heat pumps
+++++++++++++++++++++++++

Heat pumps supplying individual buildings are first distributed to each medium-voltage grid district.
These capacities are later on further disaggregated to single buildings. Similar to central heat pumps,
individual heat pumps are modeled with a time-dependent coefficient of performance
depending on the temperature data.

The distribution of the national capacities to each medium-voltage grid district is
proportional to the heat demand outside of district heating grids.

The heat pump capacity per MV grid district is further disaggregated to individual
buildings based on the building's peak heat demand.
For the eGon2035, reGon2037 and reGon2045 scenarios this is conducted in the dataset
:py:class:`HeatPumpsCascade <egon.data.datasets.heat_supply.individual_heating.HeatPumpsCascade>`.
The heat pump capacity per building is written to database table
:py:class:`demand.egon_hp_capacity_buildings
<egon.data.datasets.heat_supply.individual_heating.EgonHpCapacityBuildings>`.
The peak heat demand per building is written to database table
:py:class:`demand.egon_building_heat_peak_loads
<egon.data.datasets.heat_supply.individual_heating.BuildingHeatPeakLoads>`.

To disaggregate the total heat pump capacity per MV grid, first, the minimum required
heat pump capacity per building is determined. To this end, an approach from the
`network development plan <https://www.netzentwicklungsplan.de/sites/default/files/paragraphs-files/Szenariorahmenentwurf_NEP2035_2021_1.pdf>`_
(pp.46-47) is used where the heat pump capacity of a building is calculated by dividing the peak heat
demand of the building by a minimum assumed COP of 1.7 and multiplying it by a flexibility factor of
24/18 that is taking into account that power supply of heat pumps can be interrupted for up
to six hours by the local distribution grid operator.
Scenarios with ``individual_heating_shares`` (reGon2037, reGon2045) replace the fixed
COP by the COP of the MV grid's weather cell in the hour of the building's peak heat
demand (see :py:func:`get_cop_at_peak_per_building`).
This is the same COP time series as used for the heat pumps in eTraGo.

After the determination of the minimum required heat pump capacity per building, the
total heat pump capacity per MV grid district is distributed to buildings inside the
grid district based on the minimum required heat pump capacity.
Heat pumps and gas boilers can be
used for individual heating. Therefore, it needs to be chosen which buildings
are assigned a heat pump and which are assigned a gas boiler. To this end,
buildings are randomly chosen until the MV grid's total
heat pump capacity is reached (see
:py:func:`determine_buildings_with_hp_in_mv_grid
<egon.data.datasets.heat_supply.individual_heating.determine_buildings_with_hp_in_mv_grid>`).
Buildings with PV rooftop plants are set to be more likely to be assigned a heat pump. In case
the minimum heat pump capacity of all chosen buildings is smaller than the total
heat pump capacity of the MV grid but adding another building would exceed the total
heat pump capacity of the MV grid, the remaining capacity is distributed to all
buildings with heat pumps proportionally to their respective minimum required
heat pump capacity.

Drawbacks and limitations as well as challenges of the determination of the minimum
required heat pump capacity and the disaggregation to individual buildings
are discussed in the respective dataset docstring of
:py:class:`HeatPumpsCascade <egon.data.datasets.heat_supply.individual_heating.HeatPumpsCascade>`.

.. _indiv-heating-shares:

Individual heating by technology shares
+++++++++++++++++++++++++++++++++++++++

The method described above (eGon2035 and the status quo scenarios) starts
from a heat pump capacity per scenario, which is distributed to the MV grid
districts and then to buildings. reGon2037 and reGon2045 do not have such a
capacity target. Instead, the heat parameter
defines which share of the decentral heat demand of each MV grid district is
covered by each technology. The assignment is done per MV grid district in
:py:func:`determine_heating_technologies_by_share_per_mvgd
<egon.data.datasets.heat_supply.individual_heating.determine_heating_technologies_by_share_per_mvgd>`:

#. Buildings get a heat pump until the heat pump share of the grid's annual
   decentral heat demand is reached. Buildings that already had a heat pump
   in the previous scenario keep it. Further buildings are chosen in random
   order, buildings with rooftop PV being prefered.
   Buildings whose heat pump would be smaller than 5 kW are skipped.
#. The remaining buildings, in the same order, get a resistive heater until
   the resistive heater share is reached.
#. All buildings left are supplied by gas boilers.

As buildings are added as a whole, each share is reached from below.

In reGon2045, all buildings that do not get a heat pump are supplied by a
resistive heater, regardless of its share (heat parameter
``individual_heating_remainder``). No individual gas boilers remain.

The resistive heaters are sized to the building's peak heat demand divided by
the efficiency of rural resistive heaters. Their capacity per building is
written to database table demand.egon_resistive_heater_capacity_buildings.


Individual gas boilers
+++++++++++++++++++++++

All residential and CTS buildings that are neither supplied by a district heating grid nor an individual renewable heating technology are supplied by gas boilers. The demand time series of these buildings are multiplied by the efficiency of gas boilers and aggregated per methane grid node. In reGon2045 there are no gas boilers.

All heat supply categories are implemented in the dataset :py:class:`HeatSupply <egon.data.datasets.heat_supply.HeatSupply>`. The data is stored in the tables :py:class:`demand.egon_district_heating <egon.data.datasets.heat_supply.EgonDistrictHeatingSupply>` and  :py:class:`demand.egon_individual_heating <egon.data.datasets.heat_supply.EgonIndividualHeatingSupply>`.
