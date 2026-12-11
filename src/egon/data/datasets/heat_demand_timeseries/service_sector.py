from unittest import mock
import os

from sqlalchemy.ext.declarative import declarative_base
import pandas as pd

from egon.data import config, db

try:
    from disaggregator import temporal
except ImportError as e:
    pass
from egon.data.datasets import load_sources_and_targets
from egon.data.datasets.scenario_parameters import get_sector_parameters

Base = declarative_base()

# Year of the CTS gas consumption per district and branch, which is used to
# weight the branch profiles. It is available in the cached demandregio data,
# data for the weather year 2011 is not.
CTS_GAS_CONSUMPTION_YEAR = 2017

# The disaggregator returns the NUTS3 codes valid before NUTS 2021 for these
# two districts, the census cells use the current ones. The demandregio
# dataset renames them the same way.
NUTS3_RENAMING = {"DEB16": "DEB1C", "DEB19": "DEB1D"}


def cts_heat_profiles_nuts3(year):
    """Return hourly CTS heat demand profiles per NUTS3 region

    The profiles are created by the disaggregator from gas standard load
    profiles for the calendar and the temperatures of the given year. The
    FfE API does not provide the temperatures of the weather year 2011, they
    are read from the demandregio cache in the data bundle. The profiles are
    cached in the working directory. Outdated NUTS3 codes are renamed to the
    current ones, also for cache files written before this renaming.

    Parameters
    ----------
    year : int
        Weather year

    Returns
    -------
    pandas.DataFrame
        Hourly CTS heat demand per NUTS3 region

    """
    file = f"CTS_heat_demand_profile_nuts3_{year}.csv"

    if os.path.isfile(file):
        df = pd.read_csv(file, index_col=0)
        df.columns.name = "ags_lk"
        df.index = pd.to_datetime(df.index)
        return df.rename(columns=NUTS3_RENAMING).asfreq("H")

    disagg_cts_industry = temporal.disagg_CTS_industry

    with mock.patch.object(
        temporal,
        "disagg_CTS_industry",
        lambda *args, **kwargs: disagg_cts_industry(
            *args, **{**kwargs, "year": CTS_GAS_CONSUMPTION_YEAR}
        ),
    ):
        df = temporal.disagg_temporal_gas_CTS(use_nuts3code=True, year=year)

    df = df.rename(columns=NUTS3_RENAMING)
    df.to_csv(file)
    return df


def cts_demand_per_aggregation_level(aggregation_level, scenario):
    """

    Description: Create dataframe assigining the CTS demand curve to individual zensus cell
    based on their respective NUTS3 CTS curve

    Parameters
    ----------
    aggregation_level : str
        if further processing is to be done in zensus cell level 'other'
        else 'district'

    Returns
    -------
    CTS_per_district : pandas.DataFrame
        if aggregation ='district'
            NUTS3 CTS profiles assigned to individual
            zensus cells and aggregated per district heat area id
        else
            empty dataframe
    CTS_per_grid : pandas.DataFrame
        if aggregation ='district'
            NUTS3 CTS profiles assigned to individual
            zensus cells and aggregated per mv grid subst id
        else
            empty dataframe
    CTS_per_zensus : pandas.DataFrame
        if aggregation ='district'
            empty dataframe
        else
            NUTS3 CTS profiles assigned to individual
            zensus population id

    """
    sources, targets = load_sources_and_targets("HeatTimeSeries")

    demand_nuts = db.select_dataframe(f"""
        SELECT demand, a.zensus_population_id, b.vg250_nuts3
        FROM {sources.tables["heat_demand_cts"]} a
        JOIN {sources.tables['map_zensus_vg250']} b
        ON a.zensus_population_id = b.zensus_population_id

        WHERE a.sector = 'service'
        AND a.scenario = '{scenario}'
        ORDER BY a.zensus_population_id
        """)

    CTS_profile = cts_heat_profiles_nuts3(
        get_sector_parameters("global", scenario)["weather_year"]
    ).transpose()

    CTS_per_zensus = pd.merge(
        demand_nuts[["zensus_population_id", "vg250_nuts3"]],
        CTS_profile,
        left_on="vg250_nuts3",
        right_on=CTS_profile.index,
        how="left",
    )

    # Cells without profile would get NaN in the normalisation below, which
    # makes the whole time series of their grid NaN or drops their demand
    missing = CTS_per_zensus.loc[
        CTS_per_zensus[CTS_profile.columns].isna().any(axis=1), "vg250_nuts3"
    ]
    if not missing.empty:
        regions = sorted(missing.astype(str).unique())
        raise ValueError(
            f"No CTS heat profile for {len(missing)} census cells in scenario "
            f"{scenario}, NUTS3 regions: {regions}"
        )

    CTS_per_zensus = CTS_per_zensus.drop("vg250_nuts3", axis=1)

    if aggregation_level == "district":
        district_heating = db.select_dataframe(f"""
            SELECT area_id, zensus_population_id
            FROM {sources.tables["district_heating_areas"]}
            WHERE scenario = '{scenario}'
            """)

        CTS_per_district = pd.merge(
            CTS_per_zensus,
            district_heating,
            on="zensus_population_id",
            how="inner",
        )
        CTS_per_district.set_index("area_id", inplace=True)
        CTS_per_district.drop("zensus_population_id", axis=1, inplace=True)

        CTS_per_district = CTS_per_district.groupby(lambda x: x, axis=0).sum()
        CTS_per_district = CTS_per_district.transpose()
        CTS_per_district = CTS_per_district.apply(lambda x: x / x.sum())
        CTS_per_district.columns.name = "area_id"
        CTS_per_district.reset_index(drop=True, inplace=True)

        # mv_grid = mv_grid.set_index("zensus_population_id")
        district_heating = district_heating.set_index("zensus_population_id")

        mv_grid_ind = db.select_dataframe(f"""
            SELECT bus_id, a.zensus_population_id
            FROM {sources.tables["map_zensus_grid_districts"]} a

				JOIN {sources.tables["heat_demand_cts"]} c
				ON a.zensus_population_id = c.zensus_population_id

				WHERE c.scenario = '{scenario}'
				AND c.sector = 'service'
            """)

        mv_grid_ind = mv_grid_ind[
            ~mv_grid_ind.zensus_population_id.isin(
                district_heating.index.values
            )
        ]
        CTS_per_grid = pd.merge(
            CTS_per_zensus,
            mv_grid_ind,
            on="zensus_population_id",
            how="inner",
        )
        CTS_per_grid.set_index("bus_id", inplace=True)
        CTS_per_grid.drop("zensus_population_id", axis=1, inplace=True)

        CTS_per_grid = CTS_per_grid.groupby(lambda x: x, axis=0).sum()
        CTS_per_grid = CTS_per_grid.transpose()
        CTS_per_grid = CTS_per_grid.apply(lambda x: x / x.sum())
        CTS_per_grid.columns.name = "bus_id"
        CTS_per_grid.reset_index(drop=True, inplace=True)

        CTS_per_zensus = pd.DataFrame()

    else:
        CTS_per_district = pd.DataFrame()
        CTS_per_grid = pd.DataFrame()
        CTS_per_zensus.set_index("zensus_population_id", inplace=True)

        CTS_per_zensus = CTS_per_zensus.groupby(lambda x: x, axis=0).sum()
        CTS_per_zensus = CTS_per_zensus.transpose()
        CTS_per_zensus = CTS_per_zensus.apply(lambda x: x / x.sum())
        CTS_per_zensus.columns.name = "zensus_population_id"
        CTS_per_zensus.reset_index(drop=True, inplace=True)

    return CTS_per_district, CTS_per_grid, CTS_per_zensus


def CTS_demand_scale(aggregation_level):
    """

    Description: scaling the demand curves to the annual demand of the respective aggregation level


    Parameters
    ----------
    aggregation_level : str
        aggregation_level : str
        if further processing is to be done in zensus cell level 'other'
        else 'dsitrict'

    Returns
    -------
    CTS_per_district : pandas.DataFrame
        if aggregation ='district'
            Profiles scaled up to annual demand
        else
            0
    CTS_per_grid : pandas.DataFrame
        if aggregation ='district'
            Profiles scaled up to annual demandd
        else
            0
    CTS_per_zensus : pandas.DataFrame
        if aggregation ='district'
            0
        else
           Profiles scaled up to annual demand

    """
    sources, targets = load_sources_and_targets("HeatTimeSeries")
    scenarios = config.settings()["egon-data"]["--scenarios"]

    CTS_district = pd.DataFrame()
    CTS_grid = pd.DataFrame()
    CTS_zensus = pd.DataFrame()

    for scenario in scenarios:
        (
            CTS_per_district,
            CTS_per_grid,
            CTS_per_zensus,
        ) = cts_demand_per_aggregation_level(aggregation_level, scenario)
        CTS_per_district = CTS_per_district.transpose()
        CTS_per_grid = CTS_per_grid.transpose()
        CTS_per_zensus = CTS_per_zensus.transpose()

        demand = db.select_dataframe(f"""
                SELECT demand, zensus_population_id
                FROM {sources.tables["heat_demand_cts"]}
                WHERE sector = 'service'
                AND scenario = '{scenario}'
                ORDER BY zensus_population_id
                """)

        if aggregation_level == "district":
            district_heating = db.select_dataframe(f"""
                SELECT area_id, zensus_population_id
                FROM {sources.tables["district_heating_areas"]}
                WHERE scenario = '{scenario}'
                """)

            CTS_demands_district = pd.merge(
                demand,
                district_heating,
                on="zensus_population_id",
                how="inner",
            )
            CTS_demands_district.drop(
                "zensus_population_id", axis=1, inplace=True
            )
            CTS_demands_district = CTS_demands_district.groupby(
                "area_id"
            ).sum()

            CTS_per_district = pd.merge(
                CTS_per_district,
                CTS_demands_district[["demand"]],
                how="inner",
                right_on=CTS_per_district.index,
                left_on=CTS_demands_district.index,
            )

            CTS_per_district = CTS_per_district.rename(
                columns={"key_0": "area_id"}
            )
            CTS_per_district.set_index("area_id", inplace=True)

            CTS_per_district = CTS_per_district[
                CTS_per_district.columns[:-1]
            ].multiply(CTS_per_district.demand, axis=0)

            CTS_per_district.insert(0, "scenario", scenario)

            # Keep area_id as index; area_ids repeat across scenarios, so
            # rows are only unique per (scenario, area_id)
            CTS_district = pd.concat([CTS_district, CTS_per_district])
            CTS_district = CTS_district.sort_index()

            mv_grid_ind = db.select_dataframe(f"""
                SELECT bus_id, a.zensus_population_id
                FROM {sources.tables["map_zensus_grid_districts"]} a

				JOIN {sources.tables["heat_demand_cts"]} c
				ON a.zensus_population_id = c.zensus_population_id

				WHERE c.scenario = '{scenario}'
				AND c.sector = 'service'
                """)

            mv_grid_ind = mv_grid_ind[
                ~mv_grid_ind.zensus_population_id.isin(
                    district_heating.zensus_population_id.values
                )
            ]

            CTS_demands_grid = pd.merge(
                demand,
                mv_grid_ind[["bus_id", "zensus_population_id"]],
                on="zensus_population_id",
                how="inner",
            )

            CTS_demands_grid.drop("zensus_population_id", axis=1, inplace=True)
            CTS_demands_grid = CTS_demands_grid.groupby("bus_id").sum()

            CTS_per_grid = pd.merge(
                CTS_per_grid,
                CTS_demands_grid[["demand"]],
                how="inner",
                right_on=CTS_per_grid.index,
                left_on=CTS_demands_grid.index,
            )

            CTS_per_grid = CTS_per_grid.rename(columns={"key_0": "bus_id"})
            CTS_per_grid.set_index("bus_id", inplace=True)

            CTS_per_grid = CTS_per_grid[CTS_per_grid.columns[:-1]].multiply(
                CTS_per_grid.demand, axis=0
            )

            CTS_per_grid.insert(0, "scenario", scenario)

            CTS_grid = pd.concat([CTS_grid, CTS_per_grid])
            CTS_grid = CTS_grid.sort_index()

            CTS_per_zensus = 0

        else:
            CTS_per_district = 0
            CTS_per_grid = 0

            CTS_per_zensus = pd.merge(
                CTS_per_zensus,
                demand,
                how="inner",
                right_on=CTS_per_zensus.index,
                left_on=demand.zensus_population_id,
            )
            CTS_per_zensus = CTS_per_zensus.drop("key_0", axis=1)
            CTS_per_zensus.set_index("zensus_population_id", inplace=True)

            CTS_per_zensus = CTS_per_zensus[
                CTS_per_zensus.columns[:-1]
            ].multiply(CTS_per_zensus.demand, axis=0)
            CTS_per_zensus.insert(0, "scenario", scenario)

            CTS_per_zensus.reset_index(inplace=True)

            CTS_zensus = pd.concat([CTS_zensus, CTS_per_grid])
            CTS_zensus = CTS_zensus.set_index("bus_id")
            CTS_zensus = CTS_zensus.sort_index()

    return CTS_district, CTS_grid, CTS_zensus
