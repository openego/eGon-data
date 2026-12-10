"""
Home Battery allocation to buildings

Main module for allocation of home batteries onto buildings and sizing them
depending on pv rooftop system size.

**Contents of this module**

* Creation of DB tables
* Allocate given home battery capacity per mv grid to buildings with pv rooftop
  systems. The sizing of the home battery system depends on the size of the
  pv rooftop system and can be set within the *datasets.yml*. Default sizing is
  1:1 between the pv rooftop capacity (kWp) and the battery capacity (kWh).
* Write results to DB

**Configuration**

The config of this dataset can be found in *datasets.yml* in section
*home_batteries*.

**Scenarios and variations**

Assumptions can be changed within the *datasets.yml*.

Only buildings with a pv rooftop systems are considered within the allocation
process. The default sizing of home batteries is 1:1 between the pv rooftop
capacity (kWp) and the battery capacity (kWh). Reaching the exact value of the
allocation of battery capacities per grid area leads to slight deviations from
this specification.

## Methodology

The selection of buildings is done randomly until a result is reached which is
close to achieving the sizing specification.
"""

import datetime
import json

from loguru import logger
from numpy.random import RandomState
from omi.dialects import get_dialect
from sqlalchemy import Column, Float, Integer, String
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.declarative import declarative_base
import numpy as np
import pandas as pd

from egon.data import config, db
from egon.data.datasets import load_sources_and_targets
from egon.data.datasets.scenario_parameters import get_sector_parameters
from egon.data.metadata import (
    context,
    contributors,
    generate_resource_fields_from_db_table,
    license_dedl,
    license_odbl,
    meta_metadata,
    sources,
)

Base = declarative_base()

# This block is added because they are constant and needs to be independant from config.dataset
CONSTANTS = {
    "cbat_ppv_ratio": 1,
    "rtol": 0.05,
    "max_it": 100,
    "deposit_id_mastr": 10491882,
    "deposit_id_data_bundle": 16576506,
}

# Real home batteries above this capacity (MW) get no building. Small battery
# storages ("Kleinbatteriespeicher") are those of private households or the
# commercial sector coupled with pv rooftop plants, their capacity does not
# exceed 1 MW (BNetzA, Genehmigung des Szenariorahmens 2025-2037/2045,
# p. 68-69).
MAX_BUILDING_BATTERY_CAPACITY = 1.0

# Band of the ratio battery capacity (kW) / pv rooftop capacity of the
# building (kWp) for the random assignment of the remaining real home
# batteries. 1st and 99th percentile of the real pairs of a battery and its
# own pv plant (assigned by MaStR location or operator, status2024, buildings
# with exactly one battery, n = 1 508 262, median 0.64).
MIN_BATTERY_PV_RATIO = 0.15
MAX_BATTERY_PV_RATIO = 1.57


def get_cbat_pbat_ratio():
    """
    Mean ratio between the storage capacity and the power of the pv rooftop
    system

    Returns
    -------
    int
        Mean ratio between the storage capacity and the power of the pv
        rooftop system
    """
    sources, targets = load_sources_and_targets("Storages")

    sql = f"""
    SELECT max_hours
    FROM {sources.tables["etrago_storage"]}
    WHERE carrier = 'home_battery'
    """

    return int(db.select_dataframe(sql).iat[0, 0])


def _assign_free_pv_buildings(batteries, buildings, rng):
    """
    Assign batteries to free pv buildings of their own grid, one battery
    per building.

    The ratio of battery capacity to pv capacity of the building is to lie
    between MIN_BATTERY_PV_RATIO and MAX_BATTERY_PV_RATIO. Each battery draws
    one of the free buildings of its grid within this band at random
    (uniformly, not weighted by pv capacity). If several batteries draw the
    same building, the largest battery gets it and the others draw again
    among the buildings left. Batteries without a free building within the
    band afterwards get the free building of their grid next to the band,
    i.e. the one with the best fitting ratio.

    All batteries are handled at once per round on one array of the free
    buildings sorted by grid and pv capacity (numpy.searchsorted), there is
    no loop per battery.

    Parameters
    ----------
    batteries : pandas.DataFrame
        Batteries with columns el_capacity (MW) and bus_id.
    buildings : pandas.DataFrame
        Free pv buildings with columns building_id, bus_id and capacity
        (MW, sum of the pv rooftop plants of the building).
    rng : numpy.random.RandomState
        Random state for the draw.

    Returns
    -------
    tuple of pandas.Series
        building_id (index of `batteries`) of the batteries assigned within
        the band and of those assigned to the best fitting building outside
        of the band.
    """
    empty = pd.Series(dtype="int64")
    if batteries.empty or buildings.empty:
        return empty, empty

    buildings = buildings.sort_values(
        ["bus_id", "capacity", "building_id"], kind="stable"
    )
    building_ids = buildings["building_id"].to_numpy()
    pv_capacity = buildings["capacity"].to_numpy(dtype=float)
    grids = np.unique(buildings["bus_id"].to_numpy(dtype="int64"))

    # Sort key: position of the grid plus the pv capacity scaled to [0, 0.5),
    # so that one sorted array covers all grids.
    capacity = batteries["el_capacity"].to_numpy(dtype=float)
    scale = 2 * max(pv_capacity.max(), capacity.max() / MIN_BATTERY_PV_RATIO)
    key = (
        np.searchsorted(grids, buildings["bus_id"].to_numpy(dtype="int64"))
        + pv_capacity / scale
    )

    bus = batteries["bus_id"].fillna(-1).to_numpy(dtype="int64")
    grid = np.searchsorted(grids, bus)
    has_grid = (grid < len(grids)) & (
        grids[np.minimum(grid, len(grids) - 1)] == bus
    )
    # smallest and largest pv capacity within the band
    lower = grid + capacity / MAX_BATTERY_PV_RATIO / scale
    upper = grid + capacity / MIN_BATTERY_PV_RATIO / scale

    free = np.ones(len(key), dtype=bool)

    def draw(todo, in_band):
        """One building per battery among the free buildings."""
        free_pos = np.flatnonzero(free)
        free_key = key[free_pos]
        lo = np.searchsorted(free_key, lower[todo], side="left")
        hi = np.searchsorted(free_key, upper[todo], side="right")

        if in_band:
            found = hi > lo
            pick = lo + (rng.random_sample(len(todo)) * (hi - lo)).astype(
                "int64"
            )
        else:
            # No free building within the band (lo == hi): the neighbours
            # are the largest pv capacity below and the smallest above it.
            start = np.searchsorted(free_key, grid[todo], side="left")
            end = np.searchsorted(free_key, grid[todo] + 1, side="left")
            below, above = lo - 1, lo
            has_below, has_above = below >= start, above < end
            found = has_below | has_above
            pv_below = pv_capacity[free_pos[np.clip(below, 0, None)]]
            pv_above = pv_capacity[
                free_pos[np.clip(above, None, len(free_pos) - 1)]
            ]
            with np.errstate(divide="ignore", invalid="ignore"):
                deviation_below = np.log(
                    capacity[todo] / pv_below / MAX_BATTERY_PV_RATIO
                )
                deviation_above = np.log(
                    MIN_BATTERY_PV_RATIO * pv_above / capacity[todo]
                )
            pick = np.where(
                has_below
                & (~has_above | (deviation_below <= deviation_above)),
                below,
                above,
            )

        return todo[found], free_pos[pick[found]]

    def assign(todo, in_band):
        """Draw in rounds until no battery finds a free building."""
        assigned_idx, assigned_pos = [], []
        while len(todo) > 0:
            idx, pos = draw(todo, in_band)
            # several batteries drew the same building: the largest gets it
            order = np.lexsort((idx, -capacity[idx]))
            idx, pos = idx[order], pos[order]
            _, first = np.unique(pos, return_index=True)
            free[pos[first]] = False
            assigned_idx.append(idx[first])
            assigned_pos.append(pos[first])
            # batteries without a candidate will not find one later either
            todo = np.setdiff1d(idx, idx[first])
        if not assigned_idx:
            return np.array([], dtype="int64"), np.array([], dtype="int64")
        return np.concatenate(assigned_idx), np.concatenate(assigned_pos)

    todo = np.flatnonzero(has_grid)
    band_idx, band_pos = assign(todo, in_band=True)
    best_idx, best_pos = assign(np.setdiff1d(todo, band_idx), in_band=False)

    return (
        pd.Series(building_ids[band_pos], index=batteries.index[band_idx]),
        pd.Series(building_ids[best_pos], index=batteries.index[best_idx]),
    )


def _log_assignment(scenario, step, batteries, idx, bus_id):
    """Log number, capacity and bus changes of one assignment step."""
    moved = (bus_id.loc[idx] != batteries.loc[idx, "bus_id"]).sum()
    logger.info(
        f"Scenario {scenario}: {len(idx)} of {len(batteries)} real home "
        f"batteries ({batteries.loc[idx, 'el_capacity'].sum():.1f} of "
        f"{batteries['el_capacity'].sum():.1f} MW) assigned to buildings by "
        f"{step}, {moved} of them changed their bus."
    )


def assign_real_home_batteries_to_buildings(batteries, scenario):
    """
    Assign real MaStR home batteries to buildings with pv rooftop plants
    of the scenario.

    MaStR publishes no exact coordinates for units up to 30 kW, their
    location is a substitute point per postcode and municipality. Instead
    of the nearest building to that point, a battery is assigned to the
    building of the pv plant that belongs to it according to MaStR:

    1. Same location (LokationMastrNummer): the battery and the pv plant
       are connected at the same grid connection point. A location can be
       shared by several buildings, so the batteries of a location are
       spread over its pv buildings: first the building of the pv plant
       with the same operator, then one battery per free pv building of
       the location (larger batteries on larger pv plants), and only if
       there are more batteries than free buildings evenly over all pv
       buildings of the location.
    2. Same operator (AnlagenbetreiberMastrNummer), if the operator has
       pv plants on exactly one building in the scenario.

    Several batteries can be assigned to the same building in these steps,
    if MaStR lists them with the same operator or more batteries than pv
    buildings at a location.

    3. The remaining batteries are assigned to free pv buildings (without a
       battery yet) of their grid district, i.e. the bus of their MaStR
       location, one battery per building and without changing the bus
       (see _assign_free_pv_buildings()): random building with a ratio of
       battery capacity to pv capacity between MIN_BATTERY_PV_RATIO and
       MAX_BATTERY_PV_RATIO, otherwise the free pv building with the best
       fitting ratio. Batteries in a grid without a free pv building get no
       building.

    Batteries above MAX_BUILDING_BATTERY_CAPACITY are no home batteries of
    a single building and get no building in any step.

    Parameters
    ----------
    batteries : pandas.DataFrame
        Real home batteries with columns el_capacity (MW), bus_id,
        location_mastr_id and operator_mastr_id.
    scenario : str
        Scenario name.

    Returns
    -------
    pandas.DataFrame
        Assigned batteries only (index of `batteries`) with columns
        building_id and bus_id of the building.
    """
    sources, _ = load_sources_and_targets("Storages")
    all_batteries = batteries
    too_large = batteries["el_capacity"] > MAX_BUILDING_BATTERY_CAPACITY
    batteries = batteries.loc[~too_large]

    # Buildings with pv rooftop plants of the scenario, their bus and their
    # total pv capacity
    buildings = db.select_dataframe(
        f"""
        SELECT building_id, MIN(bus_id) AS bus_id, SUM(capacity) AS capacity
        FROM {sources.tables['pv_roof_building']}
        WHERE scenario = '{scenario}'
        AND bus_id IS NOT NULL
        GROUP BY building_id;
        """,
        index_col="building_id",
    )
    n_missing = buildings["capacity"].isna().sum()
    if n_missing > 0:
        raise ValueError(
            f"Scenario {scenario}: {n_missing} pv rooftop buildings without "
            f"capacity in {sources.tables['pv_roof_building']}, the "
            f"assignment of home batteries needs the pv capacity of each "
            f"building."
        )

    # Real pv plants of these buildings and their MaStR ids
    pv = db.select_dataframe(
        f"""
        SELECT rb.building_id, rb.capacity,
               pv.location_mastr_id, pv.operator_mastr_id
        FROM {sources.tables['pv_roof_building']} rb
        JOIN {sources.tables['mastr_pv']} pv
            ON pv.gens_id = rb.gens_id
        WHERE rb.scenario = '{scenario}'
        AND rb.bus_id IS NOT NULL;
        """
    )

    building_id = pd.Series(np.nan, index=batteries.index)

    # 1. Same location. A location can be shared by several buildings, so
    # the batteries of a location are spread over its pv buildings.
    pv_location = pv.dropna(subset=["location_mastr_id"]).sort_values(
        ["capacity", "building_id"], ascending=[False, True]
    )
    at_location = batteries["location_mastr_id"].isin(
        pv_location["location_mastr_id"]
    )

    # 1a. Building of the pv plant with the same operator at the location
    by_location_operator = (
        pv_location.dropna(subset=["operator_mastr_id"])
        .drop_duplicates(subset=["location_mastr_id", "operator_mastr_id"])
        .set_index(["location_mastr_id", "operator_mastr_id"])["building_id"]
    )
    keys = pd.MultiIndex.from_frame(
        batteries.loc[at_location, ["location_mastr_id", "operator_mastr_id"]]
    )
    building_id.loc[at_location] = by_location_operator.reindex(
        keys
    ).to_numpy()

    # 1b. Remaining batteries one per free pv building of the location,
    # larger batteries on buildings with larger pv plants. If there are
    # more batteries than free buildings, the rest is spread evenly over
    # all pv buildings of the location.
    rest = batteries.loc[at_location & building_id.isna()].sort_values(
        "el_capacity", ascending=False, kind="stable"
    )
    location_buildings = pv_location.drop_duplicates(
        subset=["location_mastr_id", "building_id"]
    ).loc[:, ["location_mastr_id", "building_id"]]
    location_buildings = location_buildings.loc[
        location_buildings["location_mastr_id"].isin(
            rest["location_mastr_id"]
        )
    ]
    location_buildings["occupied"] = location_buildings["building_id"].isin(
        building_id.dropna()
    )
    # free buildings first, within each group by descending pv capacity
    location_buildings = location_buildings.sort_values(
        ["location_mastr_id", "occupied"], kind="stable"
    )
    location_buildings["rank"] = location_buildings.groupby(
        "location_mastr_id"
    ).cumcount()
    n_location_buildings = location_buildings.groupby(
        "location_mastr_id"
    ).size()
    rank = rest.groupby("location_mastr_id", sort=False).cumcount() % rest[
        "location_mastr_id"
    ].map(n_location_buildings)
    building_id.loc[rest.index] = (
        location_buildings.set_index(["location_mastr_id", "rank"])[
            "building_id"
        ]
        .reindex(pd.MultiIndex.from_arrays([rest["location_mastr_id"], rank]))
        .to_numpy()
    )
    by_location_idx = building_id.dropna().index

    # 2. Same operator with pv plants on exactly one building
    pv_operator = pv.dropna(subset=["operator_mastr_id"])
    n_buildings = pv_operator.groupby("operator_mastr_id")[
        "building_id"
    ].nunique()
    by_operator = (
        pv_operator.loc[
            pv_operator.operator_mastr_id.isin(
                n_buildings.index[n_buildings == 1]
            )
        ]
        .drop_duplicates(subset="operator_mastr_id")
        .set_index("operator_mastr_id")["building_id"]
    )
    building_id = building_id.fillna(
        batteries["operator_mastr_id"].map(by_operator)
    )
    by_operator_idx = building_id.dropna().index.difference(by_location_idx)

    # 3. Remaining batteries: random free pv building of their grid with a
    # plausible ratio of battery to pv capacity, otherwise the best fitting
    rest = batteries.loc[building_id.isna()]
    free = buildings.loc[~buildings.index.isin(building_id.dropna())]
    by_band, by_best_fit = _assign_free_pv_buildings(
        rest,
        free.reset_index(),
        RandomState(int(config.settings()["egon-data"]["--random-seed"])),
    )
    building_id.loc[by_band.index] = by_band
    building_id.loc[by_best_fit.index] = by_best_fit

    building_id = building_id.dropna().astype("int64")
    assigned = pd.DataFrame(
        {
            "building_id": building_id,
            "bus_id": buildings.loc[building_id, "bus_id"]
            .astype("int64")
            .to_numpy(),
        },
        index=building_id.index,
    )

    for step, idx in [
        ("location (LokationMastrNummer)", by_location_idx),
        ("operator (AnlagenbetreiberMastrNummer)", by_operator_idx),
        (
            "random free pv building in the grid with a ratio of battery to "
            f"pv capacity of {MIN_BATTERY_PV_RATIO}-{MAX_BATTERY_PV_RATIO}",
            by_band.index,
        ),
        (
            "free pv building in the grid with the best fitting ratio",
            by_best_fit.index,
        ),
    ]:
        _log_assignment(
            scenario, step, all_batteries, idx, assigned["bus_id"]
        )

    without_building = batteries.index.difference(assigned.index)
    if len(without_building) > 0:
        logger.warning(
            f"Scenario {scenario}: {len(without_building)} real home "
            f"batteries "
            f"({batteries.loc[without_building, 'el_capacity'].sum():.1f} MW)"
            f" not assigned to a building, no free pv building left in "
            f"their grid. They keep the bus of their MaStR location."
        )
    if too_large.any():
        logger.info(
            f"Scenario {scenario}: {too_large.sum()} real home batteries "
            f"({all_batteries.loc[too_large, 'el_capacity'].sum():.1f} MW) "
            f"above {MAX_BUILDING_BATTERY_CAPACITY} MW get no building and "
            f"keep the bus of their MaStR location."
        )

    return assigned


def match_real_batteries_to_buildings(scenario):
    """
    Real (MaStR) home batteries with their building.

    The building is assigned in allocate_battery_storage() (see
    assign_real_home_batteries_to_buildings()) and read from
    supply.egon_storages here, so that bus and building of a real battery
    are the same in both tables. Batteries without a building (no free pv
    building left) are not written to supply.egon_home_batteries.
    """
    _, targets = load_sources_and_targets("Storages")

    columns = [
        "scenario",
        "bus_id",
        "building_id",
        "capacity",
        "p_nom",
        "sources",
    ]

    real_batteries = db.select_dataframe(
        f"""
        SELECT bus_id, building_id, el_capacity
        FROM {targets.tables['storages']}
        WHERE carrier = 'home_battery'
        AND scenario = '{scenario}'
        AND sources ->> 'el_capacity' = 'MaStR';
        """
    )

    without_building = real_batteries.building_id.isna()
    if without_building.any():
        logger.warning(
            f"Scenario {scenario}: {without_building.sum()} real home "
            f"batteries "
            f"({real_batteries.loc[without_building, 'el_capacity'].sum():.3f}"
            f" MW) without building are missing in egon_home_batteries."
        )
    # building_id is read as float because of missing values
    result = real_batteries.loc[~without_building].astype(
        {"building_id": int}
    )

    if result.empty:
        return pd.DataFrame(columns=columns)

    cbat_pbat_ratio = get_sector_parameters("electricity", scenario)[
        "efficiency"
    ]["home_battery"]["max_hours"]

    return pd.DataFrame(
        {
            "scenario": scenario,
            "bus_id": result.bus_id,
            "building_id": result.building_id,
            "p_nom": result.el_capacity,
            "capacity": result.el_capacity * cbat_pbat_ratio,
            "sources": [{"el_capacity": "MaStR"}] * len(result),
        }
    )


def allocate_home_batteries_to_buildings():
    """
    Allocate home battery storage systems to buildings with pv rooftop systems
    """
    sources, targets = load_sources_and_targets("Storages")

    scenarios = config.settings()["egon-data"]["--scenarios"]

    cbat_ppv_ratio = CONSTANTS["cbat_ppv_ratio"]
    rtol = CONSTANTS["rtol"]
    max_it = CONSTANTS["max_it"]

    df_list = []

    for scenario in scenarios:
        # Real batteries with their building first, so the modeled
        # (residual) sampling below can exclude buildings already taken and
        # never assigns both a real and a modeled battery to the same
        # building.
        real_matches = match_real_batteries_to_buildings(scenario)
        df_list.append(real_matches)
        used_building_ids = set(real_matches.building_id)

        # get home battery capacity per mv grid id
        # Only the modeled (residual) rows - real batteries (tagged
        # sources->>'el_capacity'='MaStR') are handled separately above and
        # matched directly to their own building rather than sampled here.
        sql = f"""
        SELECT el_capacity as p_nom_min, bus_id as bus FROM
        {targets.tables["storages"]}
        WHERE carrier = 'home_battery'
        AND scenario = '{scenario}'
        AND sources ->> 'el_capacity' != 'MaStR';
        """
        cbat_pbat_ratio = get_sector_parameters("electricity", scenario)[
            "efficiency"
        ]["home_battery"]["max_hours"]

        home_batteries_df = db.select_dataframe(sql)

        home_batteries_df = home_batteries_df.assign(
            bat_cap=home_batteries_df.p_nom_min * cbat_pbat_ratio
        )

        sql = """
        SELECT building_id, capacity
        FROM supply.egon_power_plants_pv_roof_building
        WHERE scenario = '{}'
        AND bus_id = {}
        """

        for bus_id, bat_cap in home_batteries_df[
            ["bus", "bat_cap"]
        ].itertuples(index=False):
            # no building rows with 0 MW
            if not bat_cap > 0:
                continue

            pv_df = db.select_dataframe(sql.format(scenario, bus_id))
            pv_df = pv_df.loc[~pv_df.building_id.isin(used_building_ids)]

            pv_sum = pv_df.capacity.sum()

            if pv_sum > 0:
                grid_ratio = bat_cap / pv_sum
            else:
                if bat_cap > 0:
                    logger.error(
                        f"No free pv building in grid {bus_id} and scenario "
                        f"{scenario}; modeled home battery capacity of "
                        f"{bat_cap / cbat_pbat_ratio:.3f} MW is missing in "
                        f"egon_home_batteries."
                    )
                continue

            if grid_ratio > cbat_ppv_ratio:
                logger.warning(
                    f"In Grid {bus_id} and scenario {scenario}, the ratio of "
                    f"home storage capacity to pv rooftop capacity is above 1"
                    f" ({grid_ratio: g}). The storage capacity of pv rooftop "
                    f"systems will be high."
                )

            if grid_ratio < cbat_ppv_ratio:
                random_state = RandomState(seed=bus_id)

                n = max(int(len(pv_df) * grid_ratio), 1)

                best_df = pv_df.sample(n=n, random_state=random_state)

                i = 0

                while (
                    not np.isclose(best_df.capacity.sum(), bat_cap, rtol=rtol)
                    and i < max_it
                ):
                    sample_df = pv_df.sample(n=n, random_state=random_state)

                    if abs(best_df.capacity.sum() - bat_cap) > abs(
                        sample_df.capacity.sum() - bat_cap
                    ):
                        best_df = sample_df.copy()

                    i += 1

                    if sample_df.capacity.sum() < bat_cap:
                        n = min(n + 1, len(pv_df))
                    else:
                        n = max(n - 1, 1)

                if not np.isclose(best_df.capacity.sum(), bat_cap, rtol=rtol):
                    logger.warning(
                        f"No suitable generators could be found in Grid "
                        f"{bus_id} and scenario {scenario} to achieve the "
                        f"desired ratio between battery capacity and pv "
                        f"rooftop capacity. The ratio will be "
                        f"{bat_cap / best_df.capacity.sum()}."
                    )

                pv_df = best_df.copy()

            bat_df = pv_df.drop(columns=["capacity"]).assign(
                capacity=pv_df.capacity / pv_df.capacity.sum() * bat_cap,
                p_nom=pv_df.capacity
                / pv_df.capacity.sum()
                * bat_cap
                / cbat_pbat_ratio,
                scenario=scenario,
                bus_id=bus_id,
                sources=[
                    {
                        "el_capacity": "NEP capacity allocated based in "
                        "installed PV rooftop capacity"
                    }
                ]
                * len(pv_df),
            )

            df_list.append(bat_df)

    create_table(pd.concat(df_list, ignore_index=True))

    add_metadata()


class EgonHomeBatteries(Base):
    __tablename__ = "egon_home_batteries"
    __table_args__ = {"schema": "supply"}

    index = Column(Integer, primary_key=True, index=True)
    scenario = Column(String)
    bus_id = Column(Integer)
    building_id = Column(Integer)
    p_nom = Column(Float)
    capacity = Column(Float)
    sources = Column(JSONB)


def add_metadata():
    """
    Add metadata to table supply.egon_home_batteries
    """
    _, targets = load_sources_and_targets("Storages")

    deposit_id_mastr = CONSTANTS["deposit_id_mastr"]
    deposit_id_data_bundle = CONSTANTS["deposit_id_data_bundle"]

    contris = contributors(["kh", "kh"])

    contris[0]["date"] = "2023-03-15"

    contris[0]["object"] = "metadata"
    contris[1]["object"] = "dataset"

    contris[0]["comment"] = "Add metadata to dataset."
    contris[1]["comment"] = "Add workflow to generate dataset."

    meta = {
        "name": targets.get_table_name("home_batteries"),
        "title": "eGon Home Batteries",
        "id": "WILL_BE_SET_AT_PUBLICATION",
        "description": "Home storage systems allocated to buildings",
        "language": "en-US",
        "keywords": ["battery", "batteries", "home", "storage", "building"],
        "publicationDate": datetime.date.today().isoformat(),
        "context": context(),
        "spatial": {
            "location": "none",
            "extent": "Germany",
            "resolution": "building",
        },
        "temporal": {
            "referenceDate": "2021-12-31",
            "timeseries": {},
        },
        "sources": [
            {
                "title": "Data bundle for egon-data",
                "description": (
                    "Data bundle for egon-data: A transparent and "
                    "reproducible data processing pipeline for energy "
                    "system modeling"
                ),
                "path": (
                    "https://zenodo.org/record/"
                    f"{deposit_id_data_bundle}#.Y_dWM4CZMVM"
                ),
                "licenses": [license_dedl(attribution="© Cußmann, Ilka")],
            },
            {
                "title": ("open-MaStR power unit registry for eGo^n project"),
                "description": (
                    "Data from Marktstammdatenregister (MaStR) data using "
                    "the data dump from 2022-11-17 for eGon-data."
                ),
                "path": (f"https://zenodo.org/record/{deposit_id_mastr}"),
                "licenses": [license_dedl(attribution="© Amme, Jonathan")],
            },
            # 'sources()' correctly refers to the function from metadata
            sources()["openstreetmap"],
            sources()["era5"],
            sources()["vg250"],
            sources()["egon-data"],
            sources()["nep2021"],
            sources()["mastr"],
            sources()["technology-data"],
        ],
        "licenses": [license_odbl("© eGon development team")],
        "contributors": contris,
        "resources": [
            {
                "profile": "tabular-data-resource",
                "name": targets.get_table_name("home_batteries"),
                "path": "None",
                "format": "PostgreSQL",
                "encoding": "UTF-8",
                "schema": {
                    "fields": generate_resource_fields_from_db_table(
                        targets.get_table_schema("home_batteries"),
                        # FIX: Use [-1] to get the table name safely (works with or without 'schema.' prefix)
                        targets.get_table_name("home_batteries").split(".")[
                            -1
                        ],
                    ),
                    "primaryKey": "index",
                },
                "dialect": {"delimiter": "", "decimalSeparator": ""},
            }
        ],
        "review": {"path": "", "badge": ""},
        "metaMetadata": meta_metadata(),
        "_comment": {
            "metadata": (
                "Metadata documentation and explanation (https://github.com/"
                "OpenEnergyPlatform/oemetadata/blob/master/metadata/v141/"
                "metadata_key_description.md)"
            ),
            "dates": (
                "Dates and time must follow the ISO8601 including time zone "
                "(YYYY-MM-DD or YYYY-MM-DDThh:mm:ss±hh)"
            ),
            "units": "Use a space between numbers and units (100 m)",
            "languages": (
                "Languages must follow the IETF (BCP47) format (en-GB, en-US, "
                "de-DE)"
            ),
            "licenses": (
                "License name must follow the SPDX License List "
                "(https://spdx.org/licenses/)"
            ),
            "review": (
                "Following the OEP Data Review (https://github.com/"
                "OpenEnergyPlatform/data-preprocessing/wiki)"
            ),
            "none": "If not applicable use (none)",
        },
    }

    dialect = get_dialect(f"oep-v{meta_metadata()['metadataVersion'][4:7]}")()

    meta = dialect.compile_and_render(dialect.parse(json.dumps(meta)))

    db.submit_comment(
        f"'{json.dumps(meta)}'",
        targets.get_table_schema("home_batteries"),
        targets.get_table_name("home_batteries").split(".")[-1],
    )


def create_table(df):
    """Create mapping table home battery <-> building id"""
    engine = db.engine()

    EgonHomeBatteries.__table__.drop(bind=engine, checkfirst=True)
    EgonHomeBatteries.__table__.create(bind=engine, checkfirst=True)

    df.reset_index().to_sql(
        name=EgonHomeBatteries.__table__.name,
        schema=EgonHomeBatteries.__table__.schema,
        con=engine,
        if_exists="append",
        index=False,
        dtype={"sources": JSONB},
    )
