"""Sanity check validation rules for the gas sector."""

from egon_validation.rules.base import DataFrameRule, Severity

from egon.data.datasets.scenario_parameters import get_sector_parameters
from .demandregio import DemandRegioScenarioDemand
from .power_plants_capacity import BusExists

#: Carriers of the links, generators, loads and stores of the gas sector
GAS_CARRIERS = (
    "CH4",
    "H2",
    "H2_grid",
    "H2_saltcavern",
    "H2_overground",
    "H2_underground",
    "CH4_to_H2",
    "H2_to_CH4",
    "power_to_H2",
    "H2_to_power",
    "PtH2_waste_heat",
    "CH4_for_industry",
    "H2_for_industry",
    "OCGT",
    "H2_OCGT_conversion",
    "H2_OCGT_new",
    "H2_OCGT_load_near",
    "central_H2_CHP_heat",
    "central_gas_CHP",
    "central_gas_CHP_heat",
    "industrial_gas_CHP",
    "central_gas_boiler",
    "rural_gas_boiler",
)


class GasBusExists(BusExists):
    """Check that every gas component is connected to existing buses.

    Same check as :class:`BusExists` for the gas carriers of all eTraGo
    component tables.
    """

    def get_query(self, ctx):
        components = " UNION ALL ".join(
            f"SELECT scn_name, carrier, {column} AS bus "
            f"FROM grid.egon_etrago_{component}"
            for component, column in [
                ("link", "bus0"),
                ("link", "bus1"),
                ("generator", "bus"),
                ("load", "bus"),
                ("store", "bus"),
            ]
        )
        return f"""
        SELECT c.scn_name AS scenario,
               COUNT(*) AS n_rows,
               COUNT(*) FILTER (WHERE c.bus IS NULL) AS n_null,
               COUNT(*) FILTER (
                   WHERE c.bus IS NOT NULL AND b.bus_id IS NULL
               ) AS n_missing,
               (ARRAY_AGG(DISTINCT c.bus) FILTER (
                   WHERE c.bus IS NOT NULL AND b.bus_id IS NULL
               ))[1:5] AS missing_bus_ids
        FROM ({components}) AS c
        LEFT JOIN grid.egon_etrago_bus AS b
        ON b.bus_id = c.bus AND b.scn_name = c.scn_name
        WHERE c.carrier = ANY(:carriers)
        GROUP BY c.scn_name
        ORDER BY c.scn_name
        """

    def get_params(self, ctx):
        return {"carriers": list(GAS_CARRIERS)}


class IndustrialGasDemandTotal(DemandRegioScenarioDemand):
    """Check the industrial gas demand in Germany of one scenario.

    Same check as :class:`DemandRegioScenarioDemand` for the loads of one
    gas (``sectors``: ``["CH4"]`` or ``["H2"]``), with the national target
    ``industrial_gas_demand`` of the gas parameters.
    """

    def get_query(self, ctx):
        return f"""
        SELECT COUNT(DISTINCT l.load_id) AS n_rows, SUM(p) AS total_demand
        FROM {self.table} AS l
        JOIN grid.egon_etrago_bus AS b
        ON b.bus_id = l.bus AND b.scn_name = l.scn_name
        JOIN grid.egon_etrago_load_timeseries AS t
        ON t.load_id = l.load_id AND t.scn_name = l.scn_name
        CROSS JOIN UNNEST(t.p_set) AS p
        WHERE l.scn_name = :scenario
        AND l.carrier = ANY(:carriers)
        AND b.country = 'DE'
        """

    def get_params(self, ctx):
        return {
            "scenario": self.scenario,
            "carriers": [f"{s}_for_industry" for s in self.params["sectors"]],
        }

    def _target_from_scenario_parameters(self):
        demand = get_sector_parameters("gas", self.scenario)[
            "industrial_gas_demand"
        ]
        return sum(demand[s] for s in self.params["sectors"])


class ElectrolyserNepCapacity(DataFrameRule):
    """Check that the NEP electrolyser capacity per state can be built.

    The electrolysers are extendable and eTraGo builds the capacity per
    federal state of supply.egon_scenario_capacities. Their p_nom_max in
    each state (the one nearest to the AC bus) has to reach this capacity.

    Args:
        table: grid.egon_etrago_link
        rule_id: Unique identifier for this validation rule
    """

    def __init__(self, table: str, rule_id: str, **kwargs):
        super().__init__(rule_id=rule_id, table=table, **kwargs)
        self.kind = "sanity"

    def get_query(self, ctx):
        return f"""
        SELECT c.scenario_name AS scenario, c.nuts, c.capacity,
               COALESCE(SUM(p.p_nom_max), 0) AS potential
        FROM supply.egon_scenario_capacities AS c
        LEFT JOIN (
            SELECT l.scn_name, s.nuts, l.p_nom_max
            FROM {self.table} AS l
            JOIN grid.egon_etrago_bus AS b
            ON b.bus_id = l.bus0 AND b.scn_name = l.scn_name
            CROSS JOIN LATERAL (
                SELECT nuts FROM boundaries.vg250_lan WHERE gf = 4
                ORDER BY ST_Distance(geometry, b.geom) LIMIT 1
            ) AS s
            WHERE l.carrier = 'power_to_H2'
        ) AS p
        ON p.scn_name = c.scenario_name AND p.nuts = c.nuts
        WHERE c.carrier = 'power_to_H2'
        GROUP BY c.scenario_name, c.nuts, c.capacity
        ORDER BY c.scenario_name, c.nuts
        """

    def evaluate_df(self, df, ctx):
        below = df[df["potential"] < df["capacity"] * (1 - 1e-6)]
        success = below.empty

        return self.create_result(
            success=success,
            observed=len(below),
            expected=0,
            message=(
                f"NEP electrolyser capacity reachable in {len(df)} "
                "scenario/state combinations"
                if success
                else "Potential below the NEP capacity: "
                + "; ".join(
                    f"{row.scenario} {row.nuts}: {row.potential:,.0f} < "
                    f"{row.capacity:,.0f} MW"
                    for row in below.itertuples()
                )
            ),
            severity=Severity.INFO if success else Severity.ERROR,
        )


class OcgtMatchesPowerPlants(DataFrameRule):
    """Compare the gas turbine links with the gas and hydrogen power plants.

    Every plant of supply.egon_power_plants gets one link from the gas bus
    in Germany, so the electrical capacity has to be the same.

    Args:
        table: grid.egon_etrago_link
        rule_id: Unique identifier for this validation rule
        rtol: Relative tolerance of the deviation
    """

    def __init__(
        self, table: str, rule_id: str, rtol: float = 0.001, **kwargs
    ):
        super().__init__(rule_id=rule_id, table=table, rtol=rtol, **kwargs)
        self.kind = "sanity"

    def get_query(self, ctx):
        return f"""
        SELECT p.scenario, p.carrier, p.el_capacity AS plants_mw,
               COALESCE(l.el_capacity, 0) AS links_mw
        FROM (
            SELECT scenario, carrier, SUM(el_capacity) AS el_capacity
            FROM supply.egon_power_plants
            WHERE carrier IN ('gas', 'hydrogen')
            GROUP BY scenario, carrier
        ) AS p
        LEFT JOIN (
            SELECT k.scn_name,
                   CASE WHEN k.carrier = 'OCGT' THEN 'gas'
                   ELSE 'hydrogen' END AS carrier,
                   SUM(k.p_nom * k.efficiency) AS el_capacity
            FROM {self.table} AS k
            JOIN grid.egon_etrago_bus AS b
            ON b.bus_id = k.bus0 AND b.scn_name = k.scn_name
            WHERE k.carrier IN ('OCGT', 'H2_OCGT_conversion', 'H2_OCGT_new',
                                'H2_OCGT_load_near')
            AND b.country = 'DE'
            GROUP BY 1, 2
        ) AS l
        ON l.scn_name = p.scenario AND l.carrier = p.carrier
        ORDER BY p.scenario, p.carrier
        """

    def evaluate_df(self, df, ctx):
        deviation = (df["links_mw"] - df["plants_mw"]).abs()
        success = bool(
            (deviation <= self.params["rtol"] * df["plants_mw"]).all()
        )

        return self.create_result(
            success=success,
            observed=float(df["links_mw"].sum()),
            expected=float(df["plants_mw"].sum()),
            message="; ".join(
                f"{row.scenario} {row.carrier}: links {row.links_mw:,.1f} MW, "
                f"power plants {row.plants_mw:,.1f} MW"
                for row in df.itertuples()
            ),
            severity=Severity.INFO if success else Severity.ERROR,
        )


def final_validation_rules():
    """Return the gas rules of the dataset FinalValidations"""
    return {
        "gas": [
            GasBusExists(
                table="grid.egon_etrago_link",
                rule_id="SANITY_GAS_BUS_EXISTS",
            ),
            OcgtMatchesPowerPlants(
                table="grid.egon_etrago_link",
                rule_id="SANITY_GAS_OCGT_POWER_PLANTS",
            ),
        ],
    }
