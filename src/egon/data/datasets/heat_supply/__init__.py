"""The central module containing all code dealing with heat supply data"""

import datetime
import json
import time

from geoalchemy2.types import Geometry
from sqlalchemy import Column, Float, ForeignKey, Integer, String
from sqlalchemy.ext.declarative import declarative_base
import pandas as pd

from egon.data import config, db
from egon.data.datasets import Dataset, DatasetSources, DatasetTargets
from egon.data.datasets.district_heating_areas import EgonDistrictHeatingAreas
from egon.data.datasets.heat_supply.district_heating import (
    backup_gas_boilers,
    backup_resistive_heaters,
    backup_resistive_heaters_peak_gap,
    cascade_heat_supply,
)
from egon.data.datasets.heat_supply.geothermal import potential_germany
from egon.data.datasets.heat_supply.individual_heating import (
    cascade_heat_supply_indiv,
    create_hp_output_tables,
    get_individual_heating_shares,
)
from egon.data.datasets.scenario_parameters import get_sector_parameters
from egon.data.metadata import (
    context,
    generate_resource_fields_from_sqla_model,
    license_egon_data_odbl,
    meta_metadata,
    sources,
)
from egon_validation import ReferentialIntegrityValidation
from egon.data.validation import TableValidation
from egon.data.validation.rules.custom.sanity import (
    DistrictHeatingSupplyAreaReference,
    DistrictHeatingSupplyChpCapacity,
    DistrictHeatingSupplyScenarioTarget,
    DistrictHeatingSupplyUniqueCarrier,
    IndividualHeatingSupplyHeatPumpTarget,
)

# Will later be imported from another file.
Base = declarative_base()


class EgonDistrictHeatingSupply(Base):
    __tablename__ = "egon_district_heating"
    __table_args__ = {"schema": "supply"}
    index = Column(Integer, primary_key=True, autoincrement=True)
    district_heating_id = Column(
        Integer, ForeignKey(EgonDistrictHeatingAreas.id)
    )
    carrier = Column(String(25))
    category = Column(String(25))
    capacity = Column(Float)
    geometry = Column(Geometry("POINT", 3035))
    scenario = Column(String(50))


class EgonIndividualHeatingSupply(Base):
    __tablename__ = "egon_individual_heating"
    __table_args__ = {"schema": "supply"}
    index = Column(Integer, primary_key=True, autoincrement=True)
    mv_grid_id = Column(Integer)
    carrier = Column(String(25))
    category = Column(String(25))
    capacity = Column(Float)
    geometry = Column(Geometry("POINT", 3035))
    scenario = Column(String(50))


def create_tables():
    """Create tables for district heating areas

    Returns
    -------
        None
    """

    engine = db.engine()
    EgonDistrictHeatingSupply.__table__.drop(bind=engine, checkfirst=True)
    EgonDistrictHeatingSupply.__table__.create(bind=engine, checkfirst=True)
    EgonIndividualHeatingSupply.__table__.drop(bind=engine, checkfirst=True)
    EgonIndividualHeatingSupply.__table__.create(bind=engine, checkfirst=True)


def district_heating():
    """Insert supply for district heating areas

    Returns
    -------
    None.

    """
    sources = HeatSupply.sources
    targets = HeatSupply.targets

    db.execute_sql(f"""
        DELETE FROM {HeatSupply.targets.tables["district_heating_supply"]}
        """)

    for scenario in config.settings()["egon-data"]["--scenarios"]:
        supply = cascade_heat_supply(scenario, plotting=False)

        supply["scenario"] = scenario

        supply.to_postgis(
            HeatSupply.targets.get_table_name("district_heating_supply"),
            schema=HeatSupply.targets.get_table_schema(
                "district_heating_supply"
            ),
            con=db.engine(),
            if_exists="append",
        )

        # Backup technology of the district heating grids, gas boilers
        # unless the scenario sets another one (reGon2045: no gas)
        backup_carrier = get_sector_parameters("heat", scenario).get(
            "district_heating_backup", "gas_boiler"
        )
        if backup_carrier not in ["gas_boiler", "resistive_heater"]:
            raise ValueError(
                f"Scenario {scenario}: unknown district_heating_backup "
                f"{backup_carrier}, expected gas_boiler or resistive_heater."
            )

        # Add gas boilers as conventional backup capacities
        if backup_carrier == "gas_boiler":
            backup = backup_gas_boilers(scenario)

            backup.to_postgis(
                targets.get_table_name("district_heating_supply"),
                schema=targets.get_table_schema("district_heating_supply"),
                con=db.engine(),
                if_exists="append",
            )

        # Insert resistive heaters which are not available in status quo
        if "status" not in scenario:
            backup_rh = backup_resistive_heaters(scenario)

            if not backup_rh.empty:
                backup_rh.to_postgis(
                    targets.get_table_name("district_heating_supply"),
                    schema=targets.get_table_schema("district_heating_supply"),
                    con=db.engine(),
                    if_exists="append",
                )

        # Compare target values with the distributed supply incl. the backup
        # resistive heaters; before the peak-gap backup, which may exceed
        # the target on purpose.
        # Status quo has no targets in the table and is not checked.
        if "status" not in scenario:
            df_check = db.select_dataframe(f"""
                SELECT b.carrier, b.capacity AS target,
                COALESCE(SUM(a.capacity), 0) AS distributed,
                (COALESCE(SUM(a.capacity), 0) - b.capacity) / b.capacity
                AS deviation
                FROM {sources.tables['scenario_capacities']} b
                LEFT JOIN {targets.tables['district_heating_supply']} a
                ON a.scenario = b.scenario_name
                AND CONCAT('urban_central_', a.carrier) = b.carrier
                WHERE b.scenario_name = '{scenario}'
                AND b.carrier IN (
                    'urban_central_heat_pump',
                    'urban_central_resistive_heater',
                    'urban_central_geo_thermal',
                    'urban_central_solar_thermal_collector')
                AND b.capacity > 0
                GROUP BY b.carrier, b.capacity
                """)
            # If the deviation is > 1%, throw an error
            assert df_check.deviation.abs().max() < 0.01, (
                f"Unexpected deviation between target value and distributed "
                f"heat supply in {scenario}:\n{df_check}"
            )

        # Resistive heaters as backup instead of gas boilers. They are sized
        # on all other supply, so this has to be the last insert.
        if backup_carrier == "resistive_heater":
            backup = backup_resistive_heaters_peak_gap(scenario)

            if not backup.empty:
                backup.to_postgis(
                    targets.get_table_name("district_heating_supply"),
                    schema=targets.get_table_schema("district_heating_supply"),
                    con=db.engine(),
                    if_exists="append",
                )


def individual_heating():
    """Insert supply for individual heating

    Returns
    -------
    None.

    """
    targets = HeatSupply.targets

    for scenario in config.settings()["egon-data"]["--scenarios"]:
        db.execute_sql(f"""
            DELETE FROM {targets.tables['individual_heating_supply']}
            WHERE scenario = '{scenario}'
            """)
        # The capacities of scenarios with technology shares are the sums of
        # the building capacities and are written by HeatPumpsCascade
        if get_individual_heating_shares(scenario) is not None:
            continue

        if "status" in scenario:
            distribution_level = "national"
        else:
            distribution_level = "federal_states"

        supply = cascade_heat_supply_indiv(
            scenario, distribution_level=distribution_level, plotting=False
        )

        supply["scenario"] = scenario

        supply.to_postgis(
            targets.get_table_name("individual_heating_supply"),
            schema=targets.get_table_schema("individual_heating_supply"),
            con=db.engine(),
            if_exists="append",
        )


def metadata():
    """Write metadata for heat supply tables

    Returns
    -------
    None.

    """

    fields = generate_resource_fields_from_sqla_model(
        EgonDistrictHeatingSupply
    )

    fields_df = pd.DataFrame(data=fields).set_index("name")
    fields_df.loc["index", "description"] = "Unique identifyer"
    fields_df.loc[
        "district_heating_id", "description"
    ] = "Index of the corresponding district heating grid"
    fields_df.loc["carrier", "description"] = "Name of energy carrier"
    fields_df.loc[
        "category", "description"
    ] = "Size-category of district heating grid"
    fields_df.loc["capacity", "description"] = "Installed heating capacity"
    fields_df.loc[
        "geometry", "description"
    ] = "Location of thermal power plant"
    fields_df.loc["scenario", "description"] = "Name of corresponing scenario"

    fields_df.loc["capacity", "unit"] = "MW_th"
    fields_df.unit.fillna("none", inplace=True)

    fields = fields_df.reset_index().to_dict(orient="records")

    meta_district = {
        "name": "supply.egon_district_heating",
        "title": "eGon heat supply for district heating grids",
        "id": "WILL_BE_SET_AT_PUBLICATION",
        "description": "Heat supply technologies for district heating grids",
        "language": ["EN"],
        "publicationDate": datetime.date.today().isoformat(),
        "context": context(),
        "spatial": {
            "location": None,
            "extent": "Germany",
            "resolution": None,
        },
        "sources": [
            sources()["era5"],
            sources()["vg250"],
            sources()["egon-data"],
            sources()["egon-data_bundle"],
            sources()["openstreetmap"],
            sources()["mastr"],
            sources()["peta"],
        ],
        "licenses": [license_egon_data_odbl()],
        "contributors": [
            {
                "title": "Clara Büttner",
                "email": "http://github.com/ClaraBuettner",
                "date": time.strftime("%Y-%m-%d"),
                "object": None,
                "comment": "Imported data",
            },
        ],
        "resources": [
            {
                "profile": "tabular-data-resource",
                "name": "supply.egon_district_heating",
                "path": None,
                "format": "PostgreSQL",
                "encoding": "UTF-8",
                "schema": {
                    "fields": fields,
                    "primaryKey": ["index"],
                    "foreignKeys": [],
                },
                "dialect": {"delimiter": None, "decimalSeparator": "."},
            }
        ],
        "metaMetadata": meta_metadata(),
    }

    # Add metadata as a comment to the table
    db.submit_comment(
        "'" + json.dumps(meta_district) + "'",
        EgonDistrictHeatingSupply.__table__.schema,
        EgonDistrictHeatingSupply.__table__.name,
    )

    fields = generate_resource_fields_from_sqla_model(
        EgonIndividualHeatingSupply
    )

    fields_df = pd.DataFrame(data=fields).set_index("name")
    fields_df.loc["index", "description"] = "Unique identifyer"
    fields_df.loc[
        "mv_grid_id", "description"
    ] = "Index of the corresponding mv grid district"
    fields_df.loc["carrier", "description"] = "Name of energy carrier"
    fields_df.loc["category", "description"] = "Size-category"
    fields_df.loc["capacity", "description"] = "Installed heating capacity"
    fields_df.loc[
        "geometry", "description"
    ] = "Location of thermal power plant"
    fields_df.loc["scenario", "description"] = "Name of corresponing scenario"

    fields_df.loc["capacity", "unit"] = "MW_th"
    fields_df.unit.fillna("none", inplace=True)

    fields = fields_df.reset_index().to_dict(orient="records")

    meta_district = {
        "name": "supply.egon_individual_heating",
        "title": "eGon heat supply for individual supplied buildings",
        "id": "WILL_BE_SET_AT_PUBLICATION",
        "description": "Heat supply technologies for individual supplied buildings",
        "language": ["EN"],
        "publicationDate": datetime.date.today().isoformat(),
        "context": context(),
        "spatial": {
            "location": None,
            "extent": "Germany",
            "resolution": None,
        },
        "sources": [
            sources()["era5"],
            sources()["vg250"],
            sources()["egon-data"],
            sources()["egon-data_bundle"],
            sources()["openstreetmap"],
            sources()["mastr"],
            sources()["peta"],
        ],
        "licenses": [license_egon_data_odbl()],
        "contributors": [
            {
                "title": "Clara Büttner",
                "email": "http://github.com/ClaraBuettner",
                "date": time.strftime("%Y-%m-%d"),
                "object": None,
                "comment": "Imported data",
            },
        ],
        "resources": [
            {
                "profile": "tabular-data-resource",
                "name": "supply.egon_individual_heating",
                "path": None,
                "format": "PostgreSQL",
                "encoding": "UTF-8",
                "schema": {
                    "fields": fields,
                    "primaryKey": ["index"],
                    "foreignKeys": [],
                },
                "dialect": {"delimiter": None, "decimalSeparator": "."},
            }
        ],
        "metaMetadata": meta_metadata(),
    }

    # Add metadata as a comment to the table
    db.submit_comment(
        "'" + json.dumps(meta_district) + "'",
        EgonIndividualHeatingSupply.__table__.schema,
        EgonIndividualHeatingSupply.__table__.name,
    )


class HeatSupply(Dataset):
    """
    Select and store heat supply technologies for inidvidual and district heating

    This dataset distributes heat supply technologies to each district heating grid
    and individual supplies buildings per medium voltage grid district.
    National installed capacities are predefined from external sources within
    :py:class:`ScenarioCapacities <egon.data.datasets.scenario_capacities.ScenarioCapacities>`.
    The further distribution is done using a cascade that follows a specific order of supply technologies
    and the heat demand.


    *Dependencies*
      * :py:class:`DataBundle <egon.data.datasets.data_bundle.DataBundle>`
      * :py:class:`DistrictHeatingAreas <egon.data.datasets.district_heating_areas.DistrictHeatingAreas>`
      * :py:class:`ZensusMvGridDistricts <egon.data.datasets.zensus_mv_grid_districts.ZensusMvGridDistricts>`
      * :py:class:`Chp <egon.data.datasets.chp.Chp>`


    *Resulting tables*
      * :py:class:`supply.egon_district_heating <egon.data.datasets.heat_supply.EgonDistrictHeatingSupply>` is created and filled
      * :py:class:`supply.egon_individual_heating <egon.data.datasets.heat_supply.EgonIndividualHeatingSupply>` is created and filled

    """

    #:
    name: str = "HeatSupply"
    # When bumping this version, also bump HeatPumpsCascade and HeatEtrago:
    # create_tables drops supply.egon_individual_heating, whose rows for
    # scenarios with individual_heating_shares are written by HeatPumpsCascade,
    # and a dataset only reruns when its own version changes.
    #:
    version: str = "0.0.25"

    sources = DatasetSources(
        tables={
            "scenario_capacities": "supply.egon_scenario_capacities",
            "district_heating_areas": "demand.egon_district_heating_areas",
            "chp": "supply.egon_chp_plants",
            "federal_states": "boundaries.vg250_lan",
            "heat_demand": "demand.egon_peta_heat",
            "map_zensus_grid": "boundaries.egon_map_zensus_grid_districts",
            "map_vg250_grid": "boundaries.egon_map_mvgriddistrict_vg250",
            "mv_grids": "grid.egon_mv_grid_district",
            "map_dh": "demand.egon_map_zensus_district_heating_areas",
            "etrago_buses": "grid.egon_etrago_bus",
            "weather_cells": "supply.egon_era5_weather_cells",
            "feedin_timeseries": "supply.egon_era5_renewable_feedin",
            "district_heating_timeseries": "demand.egon_timeseries_district_heating",
        }
    )

    targets = DatasetTargets(
        tables={
            "district_heating_supply": "supply.egon_district_heating",
            "individual_heating_supply": "supply.egon_individual_heating",
        }
    )

    def __init__(self, dependencies):
        super().__init__(
            name=self.name,
            version=self.version,
            dependencies=dependencies,
            tasks=(
                # create_hp_output_tables is owned by this dataset rather than
                # by HeatPumpsStatusQuo/HeatPumpsCascade: both of those write
                # the same three tables, so a create task in either of them is
                # either registered twice (duplicate task id) or absent when
                # its own scenario type is not configured. Creating them here,
                # upstream of both, is unconditional and race-free. It is a
                # separate task from create_tables because create_tables DROPS
                # its tables, which must never happen to the heat pump output.
                {
                    create_tables,
                    create_hp_output_tables,
                },
                {
                    district_heating,
                    individual_heating,
                },
                metadata,
            ),
            validation={
                "data_quality": [
                    TableValidation(
                        table_name="supply.egon_district_heating",
                        geometry_columns=["geometry"],
                        data_type_columns={
                            "index": "integer",
                            "district_heating_id": "integer",
                            "carrier": "character varying",
                            "category": "character varying",
                            "capacity": "double precision",
                            "geometry": "geometry",
                            "scenario": "character varying",
                        },
                        # geometry is covered by the whole-table rule;
                        # the per-column rule compares with 'NaN', which
                        # PostGIS cannot do for geometries
                        not_null_columns=[
                            "district_heating_id",
                            "carrier",
                            "category",
                            "capacity",
                            "scenario",
                        ],
                        value_set_columns={
                            "carrier": [
                                "CHP",
                                "gas_boiler",
                                "geo_thermal",
                                "heat_pump",
                                "resistive_heater",
                                "solar_thermal_collector",
                            ],
                            "category": ["small", "medium", "large"],
                            "scenario": [
                                "eGon2035",
                                "reGon2037",
                                "reGon2045",
                                "status2024",
                            ],
                        },
                    ),
                    DistrictHeatingSupplyAreaReference(
                        table="supply.egon_district_heating",
                        rule_id="SANITY_DH_SUPPLY_AREA_REFERENCE",
                    ),
                    # reGon2045 has resistive heaters instead of gas boilers
                    # as backup (heat parameter district_heating_backup)
                    DistrictHeatingSupplyUniqueCarrier(
                        table="supply.egon_district_heating",
                        rule_id="SANITY_DH_SUPPLY_UNIQUE_CARRIER",
                        scenarios_without_gas_boiler=["reGon2045"],
                    ),
                    DistrictHeatingSupplyScenarioTarget(
                        table="supply.egon_district_heating",
                        rule_id="SANITY_DH_SUPPLY_SCENARIO_TARGET",
                        rtol=0.01,
                        lower_bound_only={"reGon2045": ["resistive_heater"]},
                    ),
                    DistrictHeatingSupplyChpCapacity(
                        table="supply.egon_district_heating",
                        rule_id="SANITY_DH_SUPPLY_CHP_CAPACITY",
                        rtol=0.001,
                    ),
                    TableValidation(
                        table_name="supply.egon_individual_heating",
                        geometry_columns=["geometry"],
                        data_type_columns={
                            "index": "integer",
                            "mv_grid_id": "integer",
                            "carrier": "character varying",
                            "category": "character varying",
                            "capacity": "double precision",
                            "geometry": "geometry",
                            "scenario": "character varying",
                        },
                        # geometry is covered by the whole-table rule;
                        # the per-column rule compares with 'NaN', which
                        # PostGIS cannot do for geometries
                        not_null_columns=[
                            "mv_grid_id",
                            "carrier",
                            "capacity",
                            "scenario",
                        ],
                        value_set_columns={
                            # resistive_heater rows are written by
                            # HeatPumpsCascade for share scenarios
                            "carrier": [
                                "heat_pump",
                                "gas_boiler",
                                "resistive_heater",
                            ],
                            "scenario": [
                                "eGon2035",
                                "reGon2037",
                                "reGon2045",
                                "status2024",
                            ],
                        },
                    ),
                    ReferentialIntegrityValidation(
                        table="supply.egon_individual_heating",
                        rule_id="FK_MV_GRID.egon_individual_heating",
                        fk_column="mv_grid_id",
                        ref_table="grid.egon_mv_grid_district",
                        ref_column="bus_id",
                    ),
                    IndividualHeatingSupplyHeatPumpTarget(
                        table="supply.egon_individual_heating",
                        rule_id="SANITY_INDIV_SUPPLY_HEAT_PUMP_TARGET",
                        rtol=0.01,
                    ),
                ]
            },
            proceed_on_validation_failure=True,
        )


class GeothermalPotentialGermany(Dataset):
    def __init__(self, dependencies):
        super().__init__(
            name="GeothermalPotentialGermany",
            version="0.0.2",
            dependencies=dependencies,
            tasks=(potential_germany,),
        )
