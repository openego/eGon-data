"""
The module containing all code dealing with CHP < 10MW.
"""

from sqlalchemy.orm import sessionmaker
import geopandas as gpd
import numpy as np
import pandas as pd

from egon.data import config, db
from egon.data.datasets import load_sources_and_targets
from egon.data.datasets.power_plants import (
    assign_bus_id,
    assign_voltage_level,
    filter_mastr_geometry,
    select_target,
)

# Carrier and upper el. capacity limit (MW) of existing small CHPs
# from MaStR that are placed and serve as templates for the CHP extension
SMALL_CHP_CARRIER = "gas"
MAX_SMALL_CHP_CAPACITY = 10
# MaStR operating status of existing small CHPs placed in reGon scenarios,
# same as the operating units kept in power_plants.mastr.import_mastr()
OPERATING_STATUS = ["InBetrieb", "VoruebergehendStillgelegt"]
# Share of district heating in the CHP extension if a federal state has
# no existing small CHP to derive it from
DEFAULT_SHARE_DH = 0.5


def select_template_chp(federal_state, scenario, district_heating):
    """Select existing small CHPs from MaStR as templates for the extension

    Only CHPs of :data:`SMALL_CHP_CARRIER` smaller than
    :data:`MAX_SMALL_CHP_CAPACITY` with MaStR as el. capacity source that are
    located in the federal state are used. This excludes biomass CHPs, CHPs
    from the NEP list and CHPs added by the extension itself. If the federal
    state has no such CHP, all of Germany is used as a fallback.

    Parameters
    ----------
    federal_state : str
        Name of the federal state.
    scenario : str
        Name of the scenario (e.g. 'reGon2037')
    district_heating : boolean
        Select CHPs supplying district heating (True) or industry (False)

    Returns
    -------
    pandas.DataFrame
        el_capacity, th_capacity and voltage_level of the template CHPs

    """
    sources, targets = load_sources_and_targets("Chp")

    query = f"""
        SELECT el_capacity, th_capacity, voltage_level
        FROM {targets.tables['chp_table']}
        WHERE scenario = '{scenario}'
        AND carrier = '{SMALL_CHP_CARRIER}'
        AND sources::json->>'el_capacity' = 'MaStR'
        AND district_heating = {district_heating}
        AND el_capacity < {MAX_SMALL_CHP_CAPACITY}
        {{state_filter}}
        ORDER BY el_capacity
        """
    state_filter = f"""
        AND ST_Intersects(geom, (
            SELECT ST_Union(geometry)
            FROM {sources.tables['vg250_lan']}
            WHERE REPLACE(REPLACE(gen, '-', ''), 'ü', 'ue') ='{federal_state}'))
        """

    existing_chp = db.select_dataframe(query.format(state_filter=state_filter))

    # Fail-safe: fall back to all of Germany if the state has no template
    if existing_chp.empty:
        print(
            f"No template CHP in {federal_state} for {scenario} "
            f"(district_heating={district_heating}), using all of Germany."
        )
        existing_chp = db.select_dataframe(query.format(state_filter=""))

    return existing_chp


def insert_mastr_chp(mastr_chp, EgonChp, scenario):
    """Insert MaStR data from exising CHPs into database table

    Parameters
    ----------
    mastr_chp : pandas.DataFrame
        List of existing CHPs in MaStR.
    EgonChp : class
        Class definition of database table for CHPs

    Returns
    -------
    None.

    """

    session = sessionmaker(bind=db.engine())()
    for i, row in mastr_chp.iterrows():
        entry = EgonChp(
            sources={
                "chp": "MaStR",
                "el_capacity": "MaStR",
                "th_capacity": "MaStR",
            },
            source_id={"MastrNummer": row.EinheitMastrNummer},
            carrier="gas",
            el_capacity=row.el_capacity,
            th_capacity=row.th_capacity,
            electrical_bus_id=row.bus_id,
            ch4_bus_id=row.gas_bus_id,
            district_heating=row.district_heating,
            voltage_level=row.voltage_level,
            scenario=scenario,
            geom=f"SRID=4326;POINT({row.geometry.x} {row.geometry.y})",
        )
        session.add(entry)
    session.commit()


def existing_chp_smaller_10mw(sources, MaStR_konv, EgonChp, scenario):
    """Insert existing small CHPs based on MaStR and target values

    For reGon2037 and reGon2045 only operating (:data:`OPERATING_STATUS`)
    CHPs of :data:`SMALL_CHP_CARRIER` are considered. Per federal state they
    are placed in random order as long as their summed el. capacity does
    not exceed the target; placement stops at the first CHP that does not
    fit. CHPs are never scaled. A remaining gap is filled by
    :func:`extension_per_federal_state`. eGon2035 places all existing small
    CHPs regardless of the target.

    Parameters
    ----------
    MaStR_konv : pandas.DataFrame
        List of conventional CHPs in MaStR whose location is not used
    EgonChp : class
        Class definition of database table for CHPs

    Returns
    -------
    additional_capacity : pandas.Series
        Capacity of new locations for small CHPs per federal state

    """
    
    if scenario == "eGon2035":
        existsting_chp_smaller_10mw = MaStR_konv[
            # (MaStR_konv.Nettonennleistung>0.1)
            (MaStR_konv.el_capacity <= 10)
            & (MaStR_konv.th_capacity > 0)
        ]
        # Select installed capacity per scenario and carrier
        targets = select_target("small_chp", scenario)
    
        for federal_state in targets.index:
            mastr_chp = gpd.GeoDataFrame(
                filter_mastr_geometry(existsting_chp_smaller_10mw, federal_state)
            )
    
            mastr_chp.crs = "EPSG:4326"
    
            # Assign gas bus_id
            mastr_chp_c = mastr_chp.copy()
            mastr_chp["gas_bus_id"] = db.assign_gas_bus_id(
                mastr_chp_c, scenario, "CH4"
            ).bus
    
            # Assign bus_id
            mastr_chp["bus_id"] = assign_bus_id(mastr_chp, sources).bus_id
    
            mastr_chp = assign_use_case(mastr_chp, sources, scenario)
    
            insert_mastr_chp(mastr_chp, EgonChp, scenario)
    if scenario in ["reGon2037", "reGon2045"]:
        # Keep only operating gas units; must happen before grouping, as
        # the status column is lost in the groupby
        MaStR_konv = MaStR_konv[
            MaStR_konv.EinheitBetriebsstatus.isin(OPERATING_STATUS)
            & (MaStR_konv.carrier == SMALL_CHP_CARRIER)
        ]

        # as MaStR is not yet grouped (done for eGon2035 in func:insert_large_chps)
        # it needs to be grouped in the same way
        # Aggregate units from MaStR to one power plant
        MaStR_konv = (
            MaStR_konv.groupby(
                [
                    "plz",
                    "Laengengrad",
                    "Breitengrad",
                    "carrier",
                    "city",
                    "federal_state",
                ]
            )[["el_capacity", "th_capacity", "EinheitMastrNummer"]]
            .sum(numeric_only=False)
            .reset_index()
        )
        
        MaStR_konv["voltage_level"] = assign_voltage_level(
            MaStR_konv.rename({"el_capacity": "Nettonennleistung"}, axis=1),
            sources,
        )
        
        existsting_chp_smaller_10mw = MaStR_konv[
            # (MaStR_konv.Nettonennleistung>0.1)
            (MaStR_konv.el_capacity <= MAX_SMALL_CHP_CAPACITY)
            & (MaStR_konv.th_capacity > 0)
        ]
        # Select installed capacity per scenario and carrier
        targets = select_target("small_chp", scenario)
        # Seeded random generator for a reproducible placement order
        rng = np.random.default_rng(
            config.settings()["egon-data"]["--random-seed"]
        )

        for federal_state in targets.index:
            mastr_chp = gpd.GeoDataFrame(
                filter_mastr_geometry(existsting_chp_smaller_10mw, federal_state)
            )

            # Place CHPs in random order only as long as they fit into the
            # target; cumsum is monotonic, so this stops at the first CHP
            # exceeding it. A remaining gap is filled by the extension.
            mastr_chp = mastr_chp.sample(frac=1, random_state=rng)
            mastr_chp = mastr_chp[
                mastr_chp.el_capacity.cumsum() <= targets[federal_state]
            ]

            # Nothing to place, e.g. target is 0 (reGon2045)
            if mastr_chp.empty:
                print(
                    f"No existing small CHP placed in {federal_state} "
                    f"for {scenario}"
                )
                continue

            mastr_chp.crs = "EPSG:4326"

            # Assign gas bus_id
            mastr_chp_c = mastr_chp.copy()
            mastr_chp["gas_bus_id"] = db.assign_gas_bus_id(
                mastr_chp_c, scenario, "CH4"
            ).bus

            # Assign bus_id
            mastr_chp["bus_id"] = assign_bus_id(mastr_chp, sources).bus_id

            mastr_chp = assign_use_case(mastr_chp, sources, scenario)

            insert_mastr_chp(mastr_chp, EgonChp, scenario)



def extension_to_areas(
    areas,
    additional_capacity,
    existing_chp,
    flh,
    EgonChp,
    scenario,
    district_heating=True,
):
    """Builds new CHPs on potential industry or district heating areas.

    This method can be used to distcretly extend and spatial allocate CHP
    for industry or district heating areas.
    The following steps are running in a loop until the additional
    capacity is reached:

        1. Randomly select an existing CHP < 10MW and its parameters.

        2. Select possible areas where the CHP can be located.
        It is assumed that CHPs are only build if the demand of the industry
        or district heating grid exceeds the annual energy output of the CHP.
        The energy output is calculated using the installed capacity and
        estimated full load hours.
        The thermal output is used for district heating areas. Since there are
        no explicit heat demands for industry, the electricity output and
        demands are used.

        3. Randomly select one of the possible areas.
        The areas are weighted by their annual demand, assuming that the
        possibility of building a CHP plant is higher when for large consumers.

        4. Insert allocated CHP plant into the database

        5. Substract capacity of new build CHP from the additional capacity.
        The energy demands of the areas are reduced by the estimated energy
        output of the CHP plant.

    Parameters
    ----------
    areas : geopandas.GeoDataFrame
        Possible areas for a new CHP plant, including their energy demand
    additional_capacity : float
        Overall eletcrical capacity of CHPs that should be build in MW.
    existing_chp : pandas.DataFrame
        List of existing CHP plants including electrical and thermal capacity
    flh : int
        Assumed electrical or thermal full load hours.
    EgonChp : class
        ORM-class definition of CHP database-table.
    scenario : str
        Name o the scenario (e.g. 'reGon2037')
    district_heating : boolean, optional
        State if the areas are district heating areas. The default is True.

    Returns
    -------
    None.

    """
    sources, _ = load_sources_and_targets("Chp")

    session = sessionmaker(bind=db.engine())()

    np.random.seed(seed=config.settings()["egon-data"]["--random-seed"])

    # Add new CHP as long as the additional capacity is not reached
    while additional_capacity > existing_chp.el_capacity.min():
        if district_heating:
            selected_areas = areas.loc[
                areas.demand > existing_chp.th_capacity.min() * flh, :
            ]
        else:
            selected_areas = areas.loc[
                areas.demand > existing_chp.el_capacity.min() * flh, :
            ]

        if len(selected_areas) > 0:
            selected_areas = selected_areas.to_crs(4326)
            # Assign gas bus_id
            selected_areas["gas_bus_id"] = db.assign_gas_bus_id(
                selected_areas.copy(), scenario, "CH4"
            ).bus

            # Select randomly one area from the list of possible areas
            # weighted by the share of demand
            id_area = np.random.choice(
                selected_areas.index,
                p=selected_areas.demand / selected_areas.demand.sum(),
            )
            selected_areas.drop(
                selected_areas.loc[selected_areas.index != id_area, :].index,
                inplace=True,
            )
            # selected_area = possible_areas.loc[possible_areas.index==id_area, :]

            if district_heating:
                possible_chp = existing_chp[
                    (
                        existing_chp.th_capacity * flh
                        <= selected_areas.demand.values[0]
                    )
                    & (existing_chp.el_capacity <= additional_capacity)
                ]
            else:
                possible_chp = existing_chp[
                    (
                        existing_chp.el_capacity * flh
                        <= selected_areas.demand.values[0]
                    )
                    & (existing_chp.el_capacity <= additional_capacity)
                ]

            # Select random new build CHP from list of existing CHP
            # which is smaller than the remaining capacity to distribute

            if len(possible_chp) > 0:
                id_chp = np.random.choice(range(len(possible_chp)))
                selected_chp = possible_chp.iloc[id_chp]

                # Assign bus_id
                selected_areas["voltage_level"] = selected_chp["voltage_level"]

                selected_areas_with_bus = assign_bus_id(
                    selected_areas, sources, drop_missing=True
                )

                # Skip this area if it could not be attached to any bus
                # (e.g. it is not covered by any grid district) instead
                # of failing the whole federal state extension
                if len(selected_areas_with_bus) == 0:
                    print(
                        f"Area with id {id_area} could not be assigned "
                        f"to a bus and is skipped."
                    )
                    areas = areas.drop(index=id_area)
                    continue

                selected_areas.loc[:, "bus_id"] = (
                    selected_areas_with_bus.bus_id
                )

                entry = EgonChp(
                    sources={
                        "chp": "MaStR",
                        "el_capacity": "MaStR",
                        "th_capacity": "MaStR",
                        "CHP extension algorithm": "",
                    },
                    carrier="gas extended",
                    el_capacity=selected_chp.el_capacity,
                    th_capacity=selected_chp.th_capacity,
                    district_heating=district_heating,
                    voltage_level=selected_chp.voltage_level,
                    electrical_bus_id=int(selected_areas.bus_id),
                    ch4_bus_id=int(selected_areas.gas_bus_id),
                    scenario=scenario,
                    geom=f"""
                            SRID=4326;
                            POINT({selected_areas.geom.values[0].x} {selected_areas.geom.values[0].y})
                            """,
                )
                if district_heating:
                    entry.district_heating_area_id = int(
                        selected_areas.area_id
                    )

                session.add(entry)
                session.commit()

                # Reduce additional capacity by newly build CHP
                additional_capacity -= selected_chp.el_capacity

                # Reduce the demand of the selected area by the estimated
                # enrgy output of the CHP
                if district_heating:
                    areas.loc[
                        areas.index[
                            areas.area_id == selected_areas.area_id.values[0]
                        ],
                        "demand",
                    ] -= (
                        selected_chp.th_capacity * flh
                    )
                else:
                    # Industrial areas are selected by electricity demand,
                    # so subtract the el. output (eGon2035 keeps th. output)
                    areas.loc[
                        areas.index[
                            areas.osm_id == selected_areas.osm_id.values[0]
                        ],
                        "demand",
                    ] -= (
                        selected_chp.th_capacity * flh
                        if scenario == "eGon2035"
                        else selected_chp.el_capacity * flh
                    )
                areas = areas[areas.demand > 0]
            else:
                print(f"{additional_capacity} MW are not matched to an area.")
                break

        else:
            print(f"{additional_capacity} MW are not matched to an area.")
            break

    return additional_capacity


def extension_district_heating(
    federal_state,
    additional_capacity,
    flh_chp,
    EgonChp,
    scenario,
    areas_without_chp_only=False,
    ):
    """Build new CHP < 10 MW for district areas considering existing CHP
    and the heat demand.

    For more details on the placement alogrithm have a look at the description
    of extension_to_areas().

    Parameters
    ----------
    federal_state : str
        Name of the federal state.
    additional_capacity : float
        Additional electrical capacity of new CHP plants in district heating
    flh_chp : int
        Assumed number of full load hours of heat output.
    EgonChp : class
        ORM-class definition of CHP database-table.
    areas_without_chp_only : boolean, optional
        Set if CHPs are only assigned to district heating areas which don't
        have an existing CHP. The default is True.
    scenario : str
        Name o the scenario (e.g. 'reGon2037')

    Returns
    -------
    None.

    """

    sources, targets = load_sources_and_targets("Chp")

    # Existing district heating CHPs in the federal state as templates,
    # eGon2035 keeps its original template selection
    if scenario == "eGon2035":
        existing_chp = db.select_dataframe(f"""
            SELECT el_capacity, th_capacity, voltage_level, b.area_id
            FROM
            {targets.tables['chp_table']} a,
            {sources.tables['district_heating_areas']} b
            WHERE a.scenario = '{scenario}'
            AND b.scenario = '{scenario}'
            AND district_heating = True
            AND ST_Intersects(
                ST_Transform(
                    ST_Centroid(geom_polygon), 4326),
                (SELECT ST_Union(geometry)
                 FROM {sources.tables['vg250_lan']}
                WHERE REPLACE(REPLACE(gen, '-', ''), 'ü', 'ue') ='{federal_state}'))
            AND el_capacity < 10
            ORDER BY el_capacity, residential_and_service_demand

            """)
    else:
        existing_chp = select_template_chp(federal_state, scenario, True)

    # Select all district heating areas without CHP

    try:
        dh_areas = db.select_geodataframe(f"""
            SELECT
            residential_and_service_demand as demand, area_id,
            ST_Transform(ST_PointOnSurface(geom_polygon), 4326)  as geom
            FROM
            {sources.tables['district_heating_areas']}
            WHERE scenario = '{scenario}'
            AND ST_Intersects(ST_Transform(ST_Centroid(geom_polygon), 4326), (
                SELECT ST_Union(d.geometry)
                FROM
                {sources.tables['vg250_lan']} d
                WHERE REPLACE(REPLACE(gen, '-', ''), 'ü', 'ue') ='{federal_state}'))
            AND area_id NOT IN (
                SELECT district_heating_area_id
                FROM {targets.tables['chp_table']}
                WHERE scenario = '{scenario}'
                AND district_heating = TRUE)
            """)
    except:
        dh_areas = gpd.GeoDataFrame(
            columns=["demand", "area_id", "geom"]
        ).set_geometry("geom")
        dh_areas = dh_areas.set_crs(3035)

    if not areas_without_chp_only:
        # Append district heating areas with CHP
        # assumed dispatch of existing CHP is substracted from remaining demand
        dh_areas = pd.concat(
            [
                dh_areas,
                db.select_geodataframe(
                    f"""
                SELECT
                b.residential_and_service_demand - sum(a.el_capacity)*{flh_chp}
                as demand, b.area_id,
                ST_Transform(ST_PointOnSurface(geom_polygon), 4326) as geom
                FROM
                {targets.tables['chp_table']} a,
                {sources.tables['district_heating_areas']} b
                WHERE b.scenario = '{scenario}'
                AND a.scenario = '{scenario}'
                AND ST_Intersects(
                    ST_Transform(ST_Centroid(geom_polygon), 4326),
                    (SELECT ST_Union(d.geometry)
                     FROM {sources.tables['vg250_lan']} d
                    WHERE REPLACE(REPLACE(gen, '-', ''), 'ü', 'ue') ='{federal_state}'))
                AND a.district_heating_area_id = b.area_id
                GROUP BY (
                    b.residential_and_service_demand,
                    b.area_id, geom_polygon)
                """,
                    epsg=3035,
                ),
            ],
            ignore_index=True,
        ).set_crs(3035, allow_override=True)

    not_distributed_capacity = extension_to_areas(
        dh_areas,
        additional_capacity,
        existing_chp,
        flh_chp,
        EgonChp,
        scenario,
        district_heating=True,
    )

    return not_distributed_capacity


def extension_industrial(federal_state, additional_capacity, flh_chp, EgonChp, scenario):
    """Build new CHP < 10 MW for industry considering existing CHP,
    osm landuse areas and electricity demands.

    For more details on the placement alogrithm have a look at the description
    of extension_to_areas().

    Parameters
    ----------
    federal_state : str
        Name of the federal state.
    additional_capacity : float
        Additional electrical capacity of new CHP plants in industry.
    flh_chp : int
        Assumed number of full load hours of electricity output.
    EgonChp : class
        ORM-class definition of CHP database-table.
    scenario : str
        Name o the scenario (e.g. 'reGon2037')

    Returns
    -------
    None.

    """

    sources, targets = load_sources_and_targets("Chp")

    # Existing industrial CHPs in the federal state as templates,
    # eGon2035 keeps its original template selection
    if scenario == "eGon2035":
        existing_chp = db.select_dataframe(f"""
            SELECT el_capacity, th_capacity, voltage_level
            FROM
            {targets.tables['chp_table']} a
            WHERE a.scenario = '{scenario}'
            AND district_heating = False
            AND el_capacity < 10
            ORDER BY el_capacity

            """)
    else:
        existing_chp = select_template_chp(federal_state, scenario, False)

    # Select all industrial areas without CHP
    industry_areas = db.select_geodataframe(f"""
        SELECT
        SUM(demand) as demand, a.osm_id,
        ST_PointOnSurface(b.geom) as geom, b.name
        FROM
        {sources.tables['industrial_demand_osm']} a,
        {sources.tables['osm_landuse']} b
        WHERE a.scenario = '{scenario}'
        AND b.id = a.osm_id
        AND NOT ST_Intersects(
            ST_Transform(b.geom, 4326),
            (SELECT ST_Union(geom) FROM
              {targets.tables['chp_table']}
              ))
        AND b.tags::json->>'landuse' = 'industrial'
        AND b.name NOT LIKE '%%kraftwerk%%'
        AND b.name NOT LIKE '%%Stadtwerke%%'
        AND b.name NOT LIKE '%%Müllverbrennung%%'
        AND b.name NOT LIKE '%%Müllverwertung%%'
        AND b.name NOT LIKE '%%Abfall%%'
        AND b.name NOT LIKE '%%Kraftwerk%%'
        AND b.name NOT LIKE '%%Wertstoff%%'
        AND b.name NOT LIKE '%%olarpark%%'
        AND b.name NOT LIKE '%%Gewerbegebiet%%'
        AND b.name NOT LIKE '%%Gewerbepark%%'
        AND ST_Intersects(
            ST_Transform(ST_Centroid(b.geom), 4326),
            (SELECT ST_Union(d.geometry)
             FROM {sources.tables['vg250_lan']} d
             WHERE REPLACE(REPLACE(gen, '-', ''), 'ü', 'ue') ='{federal_state}'))

        GROUP BY (a.osm_id, b.geom, b.name)
        ORDER BY SUM(demand)

        """)

    not_distributed_capacity = extension_to_areas(
        industry_areas,
        additional_capacity,
        existing_chp,
        flh_chp,
        EgonChp,
        scenario,
        district_heating=False,
    )

    return not_distributed_capacity


def extension_per_federal_state(federal_state, EgonChp):
    """Adds new CHP plants to meet target value per federal state.

    The additional capacity for CHPs < 10 MW is distributed discretely.
    Therefore, existing CHPs and their parameters from Marktstammdatenregister
    are randomly selected and allocated in a district heating grid.
    In order to generate a reasonable distribution, new CHPs can only
    be assigned to a district heating grid which needs additional supply
    technologies. This is estimated by the substraction of demand, and the
    assumed dispatch of a CHP considering the capacitiy and full load hours
    of each CHPs.

    Parameters
    ----------
    additional_capacity : float
        Capacity to distribute.
    federal_state : str
        Name of the federal state
    EgonChp : class
        ORM-class definition of CHP table

    Returns
    -------
    None.

    """

    sources, targets = load_sources_and_targets("Chp")
    #load scenarios from config.-file and delete statusquo-scenarios
    scenarios = [s for s in config.settings()["egon-data"]["--scenarios"] if "status" not in str(s).lower()]
    for scenario in scenarios:
    
        # Get separate schema and table name for SQL construction
        target_schema = targets.get_table_schema("chp_table")
        target_table_only = targets.get_table_name("chp_table").split(".")[-1]
    
        capacity_targets = select_target("small_chp", scenario)
    
        existing_capacity = db.select_dataframe(f"""
                SELECT SUM(el_capacity) as capacity, district_heating
                FROM {target_schema}.
                {target_table_only}
                WHERE sources::json->>'el_capacity' = 'MaStR'
                AND carrier != 'biomass'
                AND scenario = '{scenario}'
                AND ST_Intersects(geom, (
                SELECT ST_Union(geometry) FROM
                {sources.tables['vg250_lan']} b
                WHERE REPLACE(REPLACE(gen, '-', ''), 'ü', 'ue') ='{federal_state}'))
                GROUP BY district_heating
                """)
    
        print(
            f"Target capacity in {federal_state}: {capacity_targets[federal_state]} for {scenario}"
        )
        print(
            f"Existing capacity in {federal_state}: {existing_capacity.capacity.sum()} for {scenario}"
        )
    
        additional_capacity = (
            capacity_targets[federal_state] - existing_capacity.capacity.sum()
        )
    
        if additional_capacity > 0:
            # Share of district heating in the existing capacity; 0 if there
            # is no district heating stock, DEFAULT_SHARE_DH if no stock at all
            total_capacity = existing_capacity.capacity.sum()
            share_dh = (
                existing_capacity.loc[
                    existing_capacity.district_heating.eq(True), "capacity"
                ].sum()
                / total_capacity
                if total_capacity > 0
                else DEFAULT_SHARE_DH
            )
    
            flh_chp = 6000
    
            capacity_district_heating = additional_capacity * share_dh
            capacity_industry = additional_capacity * (1 - share_dh)
    
            print(f"Distributing {additional_capacity} MW_el in {federal_state} for {scenario}")
            print(
                f"Distributing {capacity_district_heating} MW_el to district heating for {scenario}"
            )
            not_distributed_capacity_dh = extension_district_heating(
                federal_state, capacity_district_heating, flh_chp, EgonChp,
                scenario,
            )
    
            if not_distributed_capacity_dh > 1:
                print(
                    f"{not_distributed_capacity_dh} MW_el were not matched to district "
                    f"heating. This capacity is added to industry for {scenario}"
                )
                capacity_industry += not_distributed_capacity_dh

            print(f"Distributing {capacity_industry} MW_el to industry for {scenario}")
            # Pass capacity_industry, which includes the capacity that could
            # not be matched to district heating, so it is not lost.
            # eGon2035 keeps its original behaviour.
            not_distributed_capacity_industry = extension_industrial(
                federal_state,
                additional_capacity * (1 - share_dh)
                if scenario == "eGon2035"
                else capacity_industry,
                flh_chp,
                EgonChp,
                scenario,
            )

            if not_distributed_capacity_industry > 1:
                print(
                    f"{not_distributed_capacity_industry} MW_el were not matched to "
                    f"industry. This capacity is added to district heating for {scenario}"
                )
    
                extension_district_heating(
                    federal_state,
                    not_distributed_capacity_industry,
                    flh_chp,
                    EgonChp,
                    scenario,
                )
    
        else:
            print(f"Decommissioning of CHP plants is not implemented for {scenario}.")


def assign_use_case(chp, sources, scenario):
    """Identifies CHPs used in district heating areas.

    A CHP plant is assigned to a district heating area if
    - it is closer than 1km to the borders of the district heating area
    - the name of the osm landuse area where the CHP is located indicates
    that it feeds into a district heating area (e.g. 'Stadtwerke')
    - it is not closer than 100m to an industrial area

    Parameters
    ----------
    chp : pandas.DataFrame
        CHPs without district_heating flag

    Returns
    -------
    chp : pandas.DataFrame
        CHPs with identification of district_heating CHPs


    """

    table_landuse = sources.tables["osm_landuse"]
    table_polygon = sources.tables["osm_polygon"]
    table_dh = sources.tables["district_heating_areas"]

    # Select osm industrial areas not including power or heat supply
    # (name not includes 'Stadtwerke', 'Kraftwerk', 'Müllverbrennung'...)
    landuse_industrial = db.select_geodataframe(
        f"""
        SELECT ST_Buffer(geom, 100) as geom,
         tags::json->>'name' as name
         FROM {table_landuse}
        WHERE tags::json->>'landuse' = 'industrial'
        AND(name NOT LIKE '%%kraftwerk%%'
        OR name NOT LIKE '%%Müllverbrennung%%'
        OR name LIKE '%%Müllverwertung%%'
        OR name NOT LIKE '%%Abfall%%'
        OR name NOT LIKE '%%Kraftwerk%%'
        OR name NOT LIKE '%%Wertstoff%%')
        """,
        epsg=4326,
    )
    # Select osm polygons where a district heating CHP is likely
    # (name includes 'Stadtwerke', 'Kraftwerk', 'Müllverbrennung'...)
    possible_dh_locations = db.select_geodataframe(
        f"""
        SELECT ST_Buffer(geom, 100) as geom,
         tags::json->>'name' as name
         FROM {table_polygon}
        WHERE name LIKE '%%Stadtwerke%%'
        OR name LIKE '%%kraftwerk%%'
        OR name LIKE '%%Müllverbrennung%%'
        OR name LIKE '%%Müllverwertung%%'
        OR name LIKE '%%Abfall%%'
        OR name LIKE '%%Kraftwerk%%'
        OR name LIKE '%%Wertstoff%%'
        """,
        epsg=4326,
    )

    # Initialize district_heating argument
    chp["district_heating"] = False
    # chp.loc[chp[chp.Nettonennleistung <= 0.15].index, 'use_case'] = 'individual'
    # Select district heating areas with buffer of 1 km
    district_heating = db.select_geodataframe(
        f"""
        SELECT area_id, ST_Buffer(geom_polygon, 1000) as geom
        FROM {table_dh}
        WHERE scenario = '{scenario}'
        """,
        epsg=4326,
    )

    # Select all CHP closer than 1km to a district heating area
    # these are possible district heating CHP
    # CHPs which are not close to a district heating area get use_case='industrial'
    close_to_dh = chp[chp.index.isin(gpd.sjoin(chp, district_heating).index)]

    # All CHP which are close to a district heating grid and intersect with
    # osm polygons whose name indicates that it could be a district heating location
    # (e.g. Stadtwerke, Heizkraftwerk, Müllverbrennung)
    # are assigned as district heating CHP
    district_heating_chp = chp[
        chp.index.isin(gpd.sjoin(close_to_dh, possible_dh_locations).index)
    ]

    # Assigned district heating CHPs are dropped from list of possible
    # district heating CHP
    close_to_dh.drop(district_heating_chp.index, inplace=True)

    # Select all CHP closer than 100m to a industrial location its name
    # doesn't indicate that it could be a district heating location
    # these CHP get use_case='industrial'
    close_to_industry = chp[
        chp.index.isin(gpd.sjoin(close_to_dh, landuse_industrial).index)
    ]

    # CHP which are close to a district heating area and not close to an
    # industrial location are assigned as district_heating_chp
    district_heating_chp = pd.concat(
        [
            district_heating_chp,
            close_to_dh[~close_to_dh.index.isin(close_to_industry.index)],
        ]
    )

    # Set district_heating = True for all district heating CHP
    chp.loc[district_heating_chp.index, "district_heating"] = True

    return chp
