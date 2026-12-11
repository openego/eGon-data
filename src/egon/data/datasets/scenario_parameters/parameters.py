"""The module containing all parameters for the scenario table"""

import pandas as pd

from egon.data.datasets import load_sources_and_targets

#: Decentral heating technologies that can be assigned a share of the
#: decentral heat demand. Buildings without any of them
#: are supplied by gas boilers. The names are the carriers in
#: supply.egon_individual_heating, and each technology needs its own sizing in
#: egon.data.datasets.heat_supply.individual_heating.
INDIVIDUAL_HEATING_SHARE_TECHNOLOGIES = ["heat_pump", "resistive_heater"]


def read_csv(year):
    _, targets = load_sources_and_targets("ScenarioParameters")
    source = targets.files["data_dir"]
    return pd.read_csv(f"{source}costs_{year}.csv")


def read_csv_interpolated(year, lower_year, upper_year):
    """Read the cost tables of two years and linearly interpolate their
    values to the given year.

    Parameters
    ----------
    year : int
        Year to interpolate the costs for.
    lower_year : int
        Year of the cost table below year.
    upper_year : int
        Year of the cost table above year.

    Returns
    -------
    pandas.DataFrame
        Cost table with the same columns as returned by read_csv.

    """
    lower = read_csv(lower_year)
    upper = read_csv(upper_year)

    keys = ["technology", "parameter"]
    merged = lower.merge(
        upper[keys + ["value", "unit"]],
        on=keys,
        how="left",
        suffixes=("", "_upper"),
        validate="one_to_one",
    )

    if (merged.unit != merged.unit_upper).any():
        raise ValueError(
            f"Units differ between costs_{lower_year} and costs_{upper_year}."
        )

    weight = (year - lower_year) / (upper_year - lower_year)
    merged["value"] = merged.value + weight * (
        merged.value_upper - merged.value
    )
    merged["source"] = (
        f"Linear interpolation of costs_{lower_year} and "
        f"costs_{upper_year}: " + merged.source.astype(str)
    )

    return merged.drop(columns=["value_upper", "unit_upper"])


def read_costs(df, technology, parameter, value_only=True):
    result = df.loc[
        (df.technology == technology) & (df.parameter == parameter)
    ].squeeze()

    # Rescale costs to EUR/MW
    if "EUR/kW" in result.unit:
        result.value *= 1e3
        result.unit = result.unit.replace("kW", "MW")

    if value_only:
        return result.value
    else:
        return result


def annualize_capital_costs(overnight_costs, lifetime, p):
    """

    Parameters
    ----------
    overnight_costs : float
        Overnight investment costs in EUR/MW or EUR/MW/km
    lifetime : int
        Number of years in which payments will be made
    p : float
        Interest rate in p.u.

    Returns
    -------
    float
        Annualized capital costs in EUR/MW/a or EUR/MW/km/a

    """

    # Calculate present value of an annuity (PVA)
    PVA = (1 / p) - (1 / (p * (1 + p) ** lifetime))

    return overnight_costs / PVA


def global_settings(scenario):
    """Returns global paramaters for the selected scenario.

    Parameters
    ----------
    scenario : str
        Name of the scenario.

    Returns
    -------
    parameters : dict
        List of global parameters

    """

    if scenario == "eGon2035":
        parameters = {
            "weather_year": 2011,
            "population_year": 2035,
            "fuel_costs": {  # Netzentwicklungsplan Strom 2035, Version 2021, 1. Entwurf, p. 39, table 6
                "oil": 73.8,  # [EUR/MWh]
                "gas": 25.6,  # [EUR/MWh]
                "coal": 20.2,  # [EUR/MWh]
                "lignite": 4.0,  # [EUR/MWh]
                "nuclear": 1.7,  # [EUR/MWh]
                "biomass": 40,  # Dummyvalue, ToDo: Find a suitable source
            },
            "co2_costs": 76.5,  # [EUR/t_CO2]
            "co2_emissions": {  # Netzentwicklungsplan Strom 2035, Version 2021, 1. Entwurf, p. 40, table 8
                "waste": 0.165,  # [t_CO2/MW_th]
                "lignite": 0.393,  # [t_CO2/MW_th]
                "gas": 0.201,  # [t_CO2/MW_th]
                "nuclear": 0.0,  # [t_CO2/MW_th]
                "oil": 0.288,  # [t_CO2/MW_th]
                "coal": 0.335,  # [t_CO2/MW_th]
                "other_non_renewable": 0.268,  # [t_CO2/MW_th]
            },
            "interest_rate": 0.05,  # [p.u.]
        }

    elif scenario == "reGon2037":
        parameters = {
            "weather_year": 2011,
            "population_year": 2037,
            "fuel_costs": {  # Netzentwicklungsplan Strom 2037, Version 2025, 2. Entwurf, p. 51, table 9
                "oil": 34.4,  # [EUR/MWh]
                "gas": 16.9,  # [EUR/MWh]
                "coal": 5.9,  # [EUR/MWh]
                "hydrogen": 47.6,  # [EUR/MWh]
                "lignite": 4.0,  # [EUR/MWh]  Netzentwicklungsplan Strom 2035, Version 2021, 1. Entwurf, p. 40, table 8
                "nuclear": 1.7,  # [EUR/MWh] Netzentwicklungsplan Strom 2035, Version 2021, 1. Entwurf, p. 40, table 8
                "biomass": 40,  # Dummyvalue, ToDo: Find a suitable source
            },
            "co2_costs": 152.7,  # [EUR/t_CO2]
            "co2_emissions": {  # Netzentwicklungsplan Strom 2037, Version 2025, 2. Entwurf, p. 51, table 10
                "waste": 0.165,  # [t_CO2/MW_th]
                "lignite": 0.393,  # [t_CO2/MW_th]
                "gas": 0.201,  # [t_CO2/MW_th]
                "nuclear": 0.0,  # [t_CO2/MW_th]
                "oil": 0.287,  # [t_CO2/MW_th]
                "coal": 0.337,  # [t_CO2/MW_th]
                "other_non_renewable": 0.268,  # [t_CO2/MW_th] Netzentwicklungsplan Strom 2035, Version 2021, 1. Entwurf, p. 40, table 8
            },
            "interest_rate": 0.05,  # [p.u.]
        }

    elif scenario == "reGon2045":
        parameters = {
            "weather_year": 2011,
            "population_year": 2045,
            "fuel_costs": {  # Netzentwicklungsplan Strom 2037, Version 2025, 2. Entwurf, p. 51, table 9
                "oil": 31.8,  # [EUR/MWh]
                "gas": 16.3,  # [EUR/MWh]
                "coal": 5.3,  # [EUR/MWh]
                "hydrogen": 51.0,  # [EUR/MWh]
                "lignite": 4.0,  # [EUR/MWh]  Netzentwicklungsplan Strom 2035, Version 2021, 1. Entwurf, p. 40, table 8
                "nuclear": 1.7,  # [EUR/MWh] Netzentwicklungsplan Strom 2035, Version 2021, 1. Entwurf, p. 40, table 8
                "biomass": 40,  # Dummyvalue, ToDo: Find a suitable source
            },
            "co2_costs": 172.5,  # [EUR/t_CO2]
            "co2_emissions": {  # Netzentwicklungsplan Strom 2037, Version 2025, 2. Entwurf, p. 51, table 10
                "waste": 0.165,  # [t_CO2/MW_th]
                "lignite": 0.393,  # [t_CO2/MW_th]
                "gas": 0.201,  # [t_CO2/MW_th]
                "nuclear": 0.0,  # [t_CO2/MW_th]
                "oil": 0.287,  # [t_CO2/MW_th]
                "coal": 0.337,  # [t_CO2/MW_th]
                "other_non_renewable": 0.268,  # [t_CO2/MW_th] Netzentwicklungsplan Strom 2035, Version 2021, 1. Entwurf, p. 40, table 8
            },
            "interest_rate": 0.05,  # [p.u.]
        }

    elif scenario == "eGon2021":
        parameters = {
            "weather_year": 2011,
            "population_year": 2021,
        }

    elif scenario == "status2024":
        parameters = {
            "weather_year": 2011,
            "population_year": 2024,
            "fuel_costs": {
                # TYNDP 2020, data for 2023 (https://2020.entsos-tyndp-scenarios.eu/fuel-commodities-and-carbon-prices/)
                "oil": 16.4 * 3.6,  # [EUR/MWh]
                "gas": 6.1 * 3.6,  # [EUR/MWh]
                "coal": 3.4 * 3.6,  # [EUR/MWh]
                "lignite": 1.1 * 3.6,  # [EUR/MWh]
                "nuclear": 0.47 * 3.6,  # [EUR/MWh]
                "biomass": read_costs(read_csv(2020), "biomass", "fuel"),
            },
            "co2_costs": 83.66,  # [EUR/t_CO2], source:
            # https://www.iwr.de/news/co2-emissionshandel-deutschland-erzielt-2023-rekordeinnahmen-von-ueber-18-mrd-euro-news38528
            "co2_emissions": {
                # Netzentwicklungsplan Strom 2037, Genehmigtr Scenariorahmen, p. 66, table 21
                # https://www.netzentwicklungsplan.de/sites/default/files/2023-01/Szenariorahmen_2037_Genehmigung.pdf
                "waste": 0.165,  # [t_CO2/MW_th]
                "lignite": 0.393,  # [t_CO2/MW_th]
                "gas": 0.201,  # [t_CO2/MW_th]
                "nuclear": 0.0,  # [t_CO2/MW_th]
                "oil": 0.288,  # [t_CO2/MW_th]
                "coal": 0.337,  # [t_CO2/MW_th]
                "other_non_renewable": 0.268,  # [t_CO2/MW_th]
            },
            "interest_rate": 0.05,  # [p.u.]
        }

    else:
        print(f"Scenario name {scenario} is not valid.")

    return parameters


def electricity(scenario):
    """Returns paramaters of the electricity sector for the selected scenario.

    Parameters
    ----------
    scenario : str
        Name of the scenario.

    Returns
    -------
    parameters : dict
        List of parameters of electricity sector

    """

    if scenario == "eGon2035":
        costs = read_csv(2035)

        parameters = {"grid_topology": "Status Quo"}
        # Insert effciencies in p.u.
        parameters["efficiency"] = {
            "oil": read_costs(costs, "oil", "efficiency"),
            "battery": {
                "store": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "dispatch": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "standing_loss": 0,
                # Source: NEP 2037/2045 (2025), 2nd draft, chapter 2, p. 50
                "max_hours": 2,
                "cyclic_state_of_charge": True,
            },
            "home_battery": {
                "store": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "dispatch": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "standing_loss": 0,
                # Source: NEP 2037/2045 (2025), 2nd draft, chapter 2, p. 50
                "max_hours": 2.5,
                "cyclic_state_of_charge": True,
            },
            "pumped_hydro": {
                "store": read_costs(costs, "PHS", "efficiency") ** 0.5,
                "dispatch": read_costs(costs, "PHS", "efficiency") ** 0.5,
                "standing_loss": 0,
                "max_hours": 6,
                "cyclic_state_of_charge": True,
            },
        }
        # Warning: Electrical parameters are set in osmTGmod, editing these values will not change the data!
        parameters["electrical_parameters"] = {
            "ac_line_110kV": {
                "s_nom": 260,  # [MVA]
                "R": 0.109,  # [Ohm/km]
                "L": 1.2,  # [mH/km]
            },
            "ac_cable_110kV": {
                "s_nom": 280,  # [MVA]
                "R": 0.0177,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
            "ac_line_220kV": {
                "s_nom": 520,  # [MVA]
                "R": 0.109,  # [Ohm/km]
                "L": 1.0,  # [mH/km]
            },
            "ac_cable_220kV": {
                "s_nom": 550,  # [MVA]
                "R": 0.0176,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
            "ac_line_380kV": {
                "s_nom": 1790,  # [MVA]
                "R": 0.028,  # [Ohm/km]
                "L": 0.8,  # [mH/km]
            },
            "ac_cable_380kV": {
                "s_nom": 925,  # [MVA]
                "R": 0.0175,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
        }

        # Insert overnight investment costs
        # Source for eHV grid costs: Netzentwicklungsplan Strom 2035, Version 2021, 2. Entwurf
        # Source for HV lines and cables: Dena Verteilnetzstudie 2021, p. 146
        parameters["overnight_cost"] = {
            "ac_ehv_overhead_line": 2.5e6
            / (
                2
                * parameters["electrical_parameters"]["ac_line_380kV"]["s_nom"]
            ),  # [EUR/km/MW]
            "ac_ehv_cable": 11.5e6
            / (
                2
                * parameters["electrical_parameters"]["ac_cable_380kV"][
                    "s_nom"
                ]
            ),  # [EUR/km/MW]
            "ac_hv_overhead_line": 0.06e6
            / parameters["electrical_parameters"]["ac_line_110kV"][
                "s_nom"
            ],  # [EUR/km/MW]
            "ac_hv_cable": 0.8e6
            / parameters["electrical_parameters"]["ac_cable_110kV"][
                "s_nom"
            ],  # [EUR/km/MW]
            "dc_overhead_line": 0.5e3,  # [EUR/km/MW]
            "dc_cable": 3.25e3,  # [EUR/km/MW]
            "dc_inverter": 0.3e6,  # [EUR/MW]
            "transformer_380_110": 17.33e3,  # [EUR/MVA]
            "transformer_380_220": 13.33e3,  # [EUR/MVA]
            "transformer_220_110": 17.5e3,  # [EUR/MVA]
            "battery inverter": read_costs(
                costs, "battery inverter", "investment"
            ),
            "battery storage": read_costs(
                costs, "battery storage", "investment"
            ),
            "home battery inverter": read_costs(
                costs, "home battery inverter", "investment"
            ),
            "home battery storage": read_costs(
                costs, "home battery storage", "investment"
            ),
        }

        parameters["lifetime"] = {
            "ac_ehv_overhead_line": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "ac_ehv_cable": read_costs(costs, "HVAC overhead", "lifetime"),
            "ac_hv_overhead_line": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "ac_hv_cable": read_costs(costs, "HVAC overhead", "lifetime"),
            "dc_overhead_line": read_costs(costs, "HVDC overhead", "lifetime"),
            "dc_cable": read_costs(costs, "HVDC overhead", "lifetime"),
            "dc_inverter": read_costs(costs, "HVDC inverter pair", "lifetime"),
            "transformer_380_110": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "transformer_380_220": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "transformer_220_110": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "battery inverter": read_costs(
                costs, "battery inverter", "lifetime"
            ),
            "battery storage": read_costs(
                costs, "battery storage", "lifetime"
            ),
            "home battery inverter": read_costs(
                costs, "home battery inverter", "lifetime"
            ),
            "home battery storage": read_costs(
                costs, "home battery storage", "lifetime"
            ),
        }
        # Insert annualized capital costs
        # lines in EUR/km/MW/a
        # transfermer, inverter, battery in EUR/MW/a
        parameters["capital_cost"] = {}

        for comp in parameters["overnight_cost"].keys():
            parameters["capital_cost"][comp] = annualize_capital_costs(
                parameters["overnight_cost"][comp],
                parameters["lifetime"][comp],
                global_settings("eGon2035")["interest_rate"],
            )

        parameters["capital_cost"]["battery"] = (
            parameters["capital_cost"]["battery inverter"]
            + parameters["efficiency"]["battery"]["max_hours"]
            * parameters["capital_cost"]["battery storage"]
        )

        parameters["capital_cost"]["home_battery"] = (
            parameters["capital_cost"]["home battery inverter"]
            + parameters["efficiency"]["home_battery"]["max_hours"]
            * parameters["capital_cost"]["home battery storage"]
        )

        # Insert marginal_costs in EUR/MWh
        # marginal cost can include fuel, C02 and operation and maintenance costs
        parameters["marginal_cost"] = {
            "oil": global_settings(scenario)["fuel_costs"]["oil"]
            / read_costs(costs, "oil", "efficiency")
            + read_costs(costs, "oil", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["oil"]
            / read_costs(costs, "oil", "efficiency"),
            "other_non_renewable": global_settings(scenario)["fuel_costs"][
                "gas"
            ]
            / read_costs(costs, "OCGT", "efficiency")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["other_non_renewable"]
            / read_costs(costs, "OCGT", "efficiency"),
            "lignite": global_settings(scenario)["fuel_costs"]["lignite"]
            / read_costs(costs, "lignite", "efficiency")
            + read_costs(costs, "lignite", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["lignite"]
            / read_costs(costs, "lignite", "efficiency"),
            "coal": global_settings(scenario)["fuel_costs"]["coal"]
            / read_costs(costs, "coal", "efficiency")
            + read_costs(costs, "coal", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["coal"]
            / read_costs(costs, "coal", "efficiency"),
            "nuclear": global_settings(scenario)["fuel_costs"]["nuclear"]
            / read_costs(costs, "nuclear", "efficiency")
            + read_costs(costs, "nuclear", "VOM"),
            "biomass": global_settings(scenario)["fuel_costs"]["biomass"]
            / read_costs(costs, "biomass", "efficiency")
            + read_costs(costs, "biomass CHP", "VOM"),
            "wind_offshore": read_costs(costs, "offwind", "VOM"),
            "wind_onshore": read_costs(costs, "onwind", "VOM"),
            "solar": read_costs(costs, "solar", "VOM"),
        }

        parameters["annual_demand"] = {
            "households": 119.0 * 1e6,  # MWh source: NEP 2021
            "CTS": 135.3 * 1e6,  # MWh source: NEP 2021
            "industry": 225.4 * 1e6,  # MWh source: NEP 2021
        }

    if scenario == "reGon2037":
        costs = read_csv_interpolated(2037, 2035, 2040)

        parameters = {"grid_topology": "Status Quo"}
        # Insert effciencies in p.u.
        parameters["efficiency"] = {
            "oil": read_costs(costs, "oil", "efficiency"),
            "battery": {
                "store": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "dispatch": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "standing_loss": 0,
                # Source: NEP 2037/2045 (2025), 2nd draft, chapter 2, p. 50
                "max_hours": 2,
                "cyclic_state_of_charge": True,
            },
            "home_battery": {
                "store": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "dispatch": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "standing_loss": 0,
                # Source: NEP 2037/2045 (2025), 2nd draft, chapter 2, p. 50
                "max_hours": 2.5,
                "cyclic_state_of_charge": True,
            },
            "pumped_hydro": {
                "store": read_costs(costs, "PHS", "efficiency") ** 0.5,
                "dispatch": read_costs(costs, "PHS", "efficiency") ** 0.5,
                "standing_loss": 0,
                "max_hours": 6,
                "cyclic_state_of_charge": True,
            },
        }
        # Warning: Electrical parameters are set in osmTGmod, editing these values will not change the data!
        parameters["electrical_parameters"] = {
            "ac_line_110kV": {
                "s_nom": 260,  # [MVA]
                "R": 0.109,  # [Ohm/km]
                "L": 1.2,  # [mH/km]
            },
            "ac_cable_110kV": {
                "s_nom": 280,  # [MVA]
                "R": 0.0177,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
            "ac_line_220kV": {
                "s_nom": 520,  # [MVA]
                "R": 0.109,  # [Ohm/km]
                "L": 1.0,  # [mH/km]
            },
            "ac_cable_220kV": {
                "s_nom": 550,  # [MVA]
                "R": 0.0176,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
            "ac_line_380kV": {
                "s_nom": 1790,  # [MVA]
                "R": 0.028,  # [Ohm/km]
                "L": 0.8,  # [mH/km]
            },
            "ac_cable_380kV": {
                "s_nom": 925,  # [MVA]
                "R": 0.0175,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
        }

        # Insert overnight investment costs
        # Source for eHV grid costs: Netzentwicklungsplan Strom 2037/2045, Version 2023, 2. Entwurf, Kostenschätzung
        # Source for HV lines and cables: Dena Verteilnetzstudie 2012, p. 146
        parameters["overnight_cost"] = {
            "ac_ehv_overhead_line": 4.5e6
            / (
                2
                * parameters["electrical_parameters"]["ac_line_380kV"]["s_nom"]
            ),  # [EUR/km/MW]
            "ac_ehv_cable": 16e6
            / (
                2
                * parameters["electrical_parameters"]["ac_cable_380kV"][
                    "s_nom"
                ]
            ),  # [EUR/km/MW]
            "ac_hv_overhead_line": 0.06e6
            / parameters["electrical_parameters"]["ac_line_110kV"][
                "s_nom"
            ],  # [EUR/km/MW]
            "ac_hv_cable": 0.8e6
            / parameters["electrical_parameters"]["ac_cable_110kV"][
                "s_nom"
            ],  # [EUR/km/MW]
            "dc_overhead_line": 0.4e3,  # [EUR/km/MW]
            "dc_cable": 3.5e3,  # [EUR/km/MW]
            "dc_inverter": 0.35e6,  # [EUR/MW]
            "transformer_380_110": 21e3,  # [EUR/MVA]
            "transformer_380_220": 15e3,  # [EUR/MVA]
            "transformer_220_110": 18e3,  # [EUR/MVA]
            "battery inverter": read_costs(
                costs, "battery inverter", "investment"
            ),
            "battery storage": read_costs(
                costs, "battery storage", "investment"
            ),
            "home battery inverter": read_costs(
                costs, "home battery inverter", "investment"
            ),
            "home battery storage": read_costs(
                costs, "home battery storage", "investment"
            ),
        }

        parameters["lifetime"] = {
            "ac_ehv_overhead_line": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "ac_ehv_cable": read_costs(costs, "HVAC overhead", "lifetime"),
            "ac_hv_overhead_line": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "ac_hv_cable": read_costs(costs, "HVAC overhead", "lifetime"),
            "dc_overhead_line": read_costs(costs, "HVDC overhead", "lifetime"),
            "dc_cable": read_costs(costs, "HVDC overhead", "lifetime"),
            "dc_inverter": read_costs(costs, "HVDC inverter pair", "lifetime"),
            "transformer_380_110": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "transformer_380_220": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "transformer_220_110": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "battery inverter": read_costs(
                costs, "battery inverter", "lifetime"
            ),
            "battery storage": read_costs(
                costs, "battery storage", "lifetime"
            ),
            "home battery inverter": read_costs(
                costs, "home battery inverter", "lifetime"
            ),
            "home battery storage": read_costs(
                costs, "home battery storage", "lifetime"
            ),
        }
        # Insert annualized capital costs
        # lines in EUR/km/MW/a
        # transfermer, inverter, battery in EUR/MW/a
        parameters["capital_cost"] = {}

        for comp in parameters["overnight_cost"].keys():
            parameters["capital_cost"][comp] = annualize_capital_costs(
                parameters["overnight_cost"][comp],
                parameters["lifetime"][comp],
                global_settings("reGon2037")["interest_rate"],
            )

        parameters["capital_cost"]["battery"] = (
            parameters["capital_cost"]["battery inverter"]
            + parameters["efficiency"]["battery"]["max_hours"]
            * parameters["capital_cost"]["battery storage"]
        )

        parameters["capital_cost"]["home_battery"] = (
            parameters["capital_cost"]["home battery inverter"]
            + parameters["efficiency"]["home_battery"]["max_hours"]
            * parameters["capital_cost"]["home battery storage"]
        )

        # Insert marginal_costs in EUR/MWh
        # marginal cost can include fuel, C02 and operation and maintenance costs
        parameters["marginal_cost"] = {
            "oil": global_settings(scenario)["fuel_costs"]["oil"]
            / read_costs(costs, "oil", "efficiency")
            + read_costs(costs, "oil", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["oil"]
            / read_costs(costs, "oil", "efficiency"),
            "other_non_renewable": global_settings(scenario)["fuel_costs"][
                "gas"
            ]
            / read_costs(costs, "OCGT", "efficiency")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["other_non_renewable"]
            / read_costs(costs, "OCGT", "efficiency"),
            "lignite": global_settings(scenario)["fuel_costs"]["lignite"]
            / read_costs(costs, "lignite", "efficiency")
            + read_costs(costs, "lignite", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["lignite"]
            / read_costs(costs, "lignite", "efficiency"),
            "coal": global_settings(scenario)["fuel_costs"]["coal"]
            / read_costs(costs, "coal", "efficiency")
            + read_costs(costs, "coal", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["coal"]
            / read_costs(costs, "coal", "efficiency"),
            "nuclear": global_settings(scenario)["fuel_costs"]["nuclear"]
            / read_costs(costs, "nuclear", "efficiency")
            + read_costs(costs, "nuclear", "VOM"),
            "biomass": global_settings(scenario)["fuel_costs"]["biomass"]
            / read_costs(costs, "biomass", "efficiency")
            + read_costs(costs, "biomass CHP", "VOM"),
            "wind_offshore": read_costs(costs, "offwind", "VOM"),
            "wind_onshore": read_costs(costs, "onwind", "VOM"),
            "solar": read_costs(costs, "solar", "VOM"),
        }

        parameters["annual_demand"] = {
            "households": 83.0
            * 1e6,  # MWh source: NEP 2025 V.2; figure 6, Scenario C 2037
            "CTS": 89.2
            * 1e6,  # MWh source: NEP 2025 V.2; figure 6, Scenario C 2037
            "industry": 309.1
            * 1e6,  # MWh source: NEP 2025 V.2; figure 6, Scenario C 2037
        }

    elif scenario == "reGon2045":
        costs = read_csv(2045)

        parameters = {"grid_topology": "Status Quo"}

        # Insert effciencies in p.u.
        parameters["efficiency"] = {
            "battery": {
                "store": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "dispatch": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "standing_loss": 0,
                # Source: NEP 2037/2045 (2025), 2nd draft, chapter 2, p. 50
                "max_hours": 2,
                "cyclic_state_of_charge": True,
            },
            "home_battery": {
                "store": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "dispatch": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "standing_loss": 0,
                # Source: NEP 2037/2045 (2025), 2nd draft, chapter 2, p. 50
                "max_hours": 2.5,
                "cyclic_state_of_charge": True,
            },
            "pumped_hydro": {
                "store": read_costs(costs, "PHS", "efficiency") ** 0.5,
                "dispatch": read_costs(costs, "PHS", "efficiency") ** 0.5,
                "standing_loss": 0,
                "max_hours": 6,
                "cyclic_state_of_charge": True,
            },
        }
        # Warning: Electrical parameters are set in osmTGmod, editing these values will not change the data!
        parameters["electrical_parameters"] = {
            "ac_line_110kV": {
                "s_nom": 260,  # [MVA]
                "R": 0.109,  # [Ohm/km]
                "L": 1.2,  # [mH/km]
            },
            "ac_cable_110kV": {
                "s_nom": 280,  # [MVA]
                "R": 0.0177,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
            "ac_line_220kV": {
                "s_nom": 520,  # [MVA]
                "R": 0.109,  # [Ohm/km]
                "L": 1.0,  # [mH/km]
            },
            "ac_cable_220kV": {
                "s_nom": 550,  # [MVA]
                "R": 0.0176,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
            "ac_line_380kV": {
                "s_nom": 1790,  # [MVA]
                "R": 0.028,  # [Ohm/km]
                "L": 0.8,  # [mH/km]
            },
            "ac_cable_380kV": {
                "s_nom": 925,  # [MVA]
                "R": 0.0175,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
        }

        # Insert overnight investment costs
        # Source for transformer costs: Netzentwicklungsplan Strom 2037/2045, Version 2023, 2. Entwurf, Kostenschätzung
        # Source for HV lines and cables: Dena Verteilnetzstudie 2021, p. 146
        parameters["overnight_cost"] = {
            "ac_ehv_overhead_line": read_costs(
                costs, "HVAC overhead", "investment"
            ),  # [EUR/km/MW]
            "ac_hv_overhead_line": 0.06e6
            / parameters["electrical_parameters"]["ac_line_110kV"][
                "s_nom"
            ],  # [EUR/km/MW]
            "ac_hv_cable": 0.8e6
            / parameters["electrical_parameters"]["ac_cable_110kV"][
                "s_nom"
            ],  # [EUR/km/MW]
            "dc_overhead_line": read_costs(
                costs, "HVDC overhead", "investment"
            ),
            "dc_cable": read_costs(costs, "HVDC overhead", "investment"),
            "dc_inverter": read_costs(
                costs, "HVDC inverter pair", "investment"
            ),
            "transformer_380_110": 21e3,  # [EUR/MVA]
            "transformer_380_220": 15e3,  # [EUR/MVA]
            "transformer_220_110": 18e3,  # [EUR/MVA]
            "battery inverter": read_costs(
                costs, "battery inverter", "investment"
            ),
            "battery storage": read_costs(
                costs, "battery storage", "investment"
            ),
            "home battery inverter": read_costs(
                costs, "home battery inverter", "investment"
            ),
            "home battery storage": read_costs(
                costs, "home battery storage", "investment"
            ),
        }

        parameters["lifetime"] = {
            "ac_ehv_overhead_line": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "ac_ehv_cable": read_costs(costs, "HVAC overhead", "lifetime"),
            "ac_hv_overhead_line": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "ac_hv_cable": read_costs(costs, "HVAC overhead", "lifetime"),
            "dc_overhead_line": read_costs(costs, "HVDC overhead", "lifetime"),
            "dc_cable": read_costs(costs, "HVDC overhead", "lifetime"),
            "dc_inverter": read_costs(costs, "HVDC inverter pair", "lifetime"),
            "transformer_380_110": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "transformer_380_220": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "transformer_220_110": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "battery inverter": read_costs(
                costs, "battery inverter", "lifetime"
            ),
            "battery storage": read_costs(
                costs, "battery storage", "lifetime"
            ),
            "home battery inverter": read_costs(
                costs, "home battery inverter", "lifetime"
            ),
            "home battery storage": read_costs(
                costs, "home battery storage", "lifetime"
            ),
        }
        # Insert annualized capital costs
        # lines in EUR/km/MW/a
        # transfermer, inverter, battery in EUR/MW/a
        parameters["capital_cost"] = {}

        for comp in parameters["overnight_cost"].keys():
            parameters["capital_cost"][comp] = annualize_capital_costs(
                parameters["overnight_cost"][comp],
                parameters["lifetime"][comp],
                global_settings("eGon2035")["interest_rate"],
            )

        parameters["capital_cost"]["battery"] = (
            parameters["capital_cost"]["battery inverter"]
            + parameters["efficiency"]["battery"]["max_hours"]
            * parameters["capital_cost"]["battery storage"]
        )

        parameters["capital_cost"]["home_battery"] = (
            parameters["capital_cost"]["home battery inverter"]
            + parameters["efficiency"]["home_battery"]["max_hours"]
            * parameters["capital_cost"]["home battery storage"]
        )

        # Insert marginal_costs in EUR/MWh
        # marginal cost can include fuel, C02 and operation and maintenance costs
        parameters["marginal_cost"] = {
            "oil": global_settings(scenario)["fuel_costs"]["oil"]
            / read_costs(costs, "oil", "efficiency")
            + read_costs(costs, "oil", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["oil"]
            / read_costs(costs, "oil", "efficiency"),
            "other_non_renewable": global_settings(scenario)["fuel_costs"][
                "gas"
            ]
            / read_costs(costs, "OCGT", "efficiency")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["other_non_renewable"]
            / read_costs(costs, "OCGT", "efficiency"),
            "lignite": global_settings(scenario)["fuel_costs"]["lignite"]
            / read_costs(costs, "lignite", "efficiency")
            + read_costs(costs, "lignite", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["lignite"]
            / read_costs(costs, "lignite", "efficiency"),
            "coal": global_settings(scenario)["fuel_costs"]["coal"]
            / read_costs(costs, "coal", "efficiency")
            + read_costs(costs, "coal", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["coal"]
            / read_costs(costs, "coal", "efficiency"),
            "nuclear": global_settings(scenario)["fuel_costs"]["nuclear"]
            / read_costs(costs, "nuclear", "efficiency")
            + read_costs(costs, "nuclear", "VOM"),
            "biomass": global_settings(scenario)["fuel_costs"]["biomass"]
            / read_costs(costs, "biomass", "efficiency")
            + read_costs(costs, "biomass CHP", "VOM"),
            "wind_offshore": read_costs(costs, "offwind", "VOM"),
            "wind_onshore": read_costs(costs, "onwind", "VOM"),
            "solar": read_costs(costs, "solar", "VOM"),
        }

        parameters["annual_demand"] = {
            "households": 76.0
            * 1e6,  # MWh source: NEP 2025 V.2; figure 6, Scenario C 2045
            "CTS": 86.0
            * 1e6,  # MWh source: NEP 2025 V.2; figure 6, Scenario C 2045
            "industry": 354.5
            * 1e6,  # MWh source: NEP 2025 V.2; figure 6, Scenario C 2045
        }

    elif scenario == "eGon2021":
        parameters = {}

    elif scenario == "status2024":
        costs = read_csv(2025)

        parameters = {"grid_topology": "Status Quo"}
        # Insert effciencies in p.u.
        parameters["efficiency"] = {
            "oil": read_costs(costs, "oil", "efficiency"),
            "battery": {
                "store": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "dispatch": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "standing_loss": 0,
                # Source: NEP 2037/2045 (2025), 2nd draft, chapter 2, p. 50
                "max_hours": 2,
                "cyclic_state_of_charge": True,
            },
            "home_battery": {
                "store": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "dispatch": read_costs(costs, "battery inverter", "efficiency")
                ** 0.5,
                "standing_loss": 0,
                # Source: NEP 2037/2045 (2025), 2nd draft, chapter 2, p. 50
                "max_hours": 2.5,
                "cyclic_state_of_charge": True,
            },
            "pumped_hydro": {
                "store": read_costs(costs, "PHS", "efficiency") ** 0.5,
                "dispatch": read_costs(costs, "PHS", "efficiency") ** 0.5,
                "standing_loss": 0,
                "max_hours": 6,
                "cyclic_state_of_charge": True,
            },
        }
        # Warning: Electrical parameters are set in osmTGmod, editing these values will not change the data!
        parameters["electrical_parameters"] = {
            "ac_line_110kV": {
                "s_nom": 260,  # [MVA]
                "R": 0.109,  # [Ohm/km]
                "L": 1.2,  # [mH/km]
            },
            "ac_cable_110kV": {
                "s_nom": 280,  # [MVA]
                "R": 0.0177,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
            "ac_line_220kV": {
                "s_nom": 520,  # [MVA]
                "R": 0.109,  # [Ohm/km]
                "L": 1.0,  # [mH/km]
            },
            "ac_cable_220kV": {
                "s_nom": 550,  # [MVA]
                "R": 0.0176,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
            "ac_line_380kV": {
                "s_nom": 1790,  # [MVA]
                "R": 0.028,  # [Ohm/km]
                "L": 0.8,  # [mH/km]
            },
            "ac_cable_380kV": {
                "s_nom": 925,  # [MVA]
                "R": 0.0175,  # [Ohm/km]
                "L": 0.3,  # [mH/km]
            },
        }

        # Insert overnight investment costs
        # Source for eHV grid costs: Netzentwicklungsplan Strom 2035, Version 2021, 2. Entwurf
        # Source for HV lines and cables: Dena Verteilnetzstudie 2021, p. 146
        parameters["overnight_cost"] = {
            "ac_ehv_overhead_line": 2.5e6
            / (
                2
                * parameters["electrical_parameters"]["ac_line_380kV"]["s_nom"]
            ),  # [EUR/km/MW]
            "ac_ehv_cable": 11.5e6
            / (
                2
                * parameters["electrical_parameters"]["ac_cable_380kV"][
                    "s_nom"
                ]
            ),  # [EUR/km/MW]
            "ac_hv_overhead_line": 0.06e6
            / parameters["electrical_parameters"]["ac_line_110kV"][
                "s_nom"
            ],  # [EUR/km/MW]
            "ac_hv_cable": 0.8e6
            / parameters["electrical_parameters"]["ac_cable_110kV"][
                "s_nom"
            ],  # [EUR/km/MW]
            "dc_overhead_line": 0.5e3,  # [EUR/km/MW]
            "dc_cable": 3.25e3,  # [EUR/km/MW]
            "dc_inverter": 0.3e6,  # [EUR/MW]
            "transformer_380_110": 17.33e3,  # [EUR/MVA]
            "transformer_380_220": 13.33e3,  # [EUR/MVA]
            "transformer_220_110": 17.5e3,  # [EUR/MVA]
            "battery inverter": read_costs(
                costs, "battery inverter", "investment"
            ),
            "battery storage": read_costs(
                costs, "battery storage", "investment"
            ),
            "home battery inverter": read_costs(
                costs, "home battery inverter", "investment"
            ),
            "home battery storage": read_costs(
                costs, "home battery storage", "investment"
            ),
        }

        parameters["lifetime"] = {
            "ac_ehv_overhead_line": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "ac_ehv_cable": read_costs(costs, "HVAC overhead", "lifetime"),
            "ac_hv_overhead_line": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "ac_hv_cable": read_costs(costs, "HVAC overhead", "lifetime"),
            "dc_overhead_line": read_costs(costs, "HVDC overhead", "lifetime"),
            "dc_cable": read_costs(costs, "HVDC overhead", "lifetime"),
            "dc_inverter": read_costs(costs, "HVDC inverter pair", "lifetime"),
            "transformer_380_110": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "transformer_380_220": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "transformer_220_110": read_costs(
                costs, "HVAC overhead", "lifetime"
            ),
            "battery inverter": read_costs(
                costs, "battery inverter", "lifetime"
            ),
            "battery storage": read_costs(
                costs, "battery storage", "lifetime"
            ),
            "home battery inverter": read_costs(
                costs, "home battery inverter", "lifetime"
            ),
            "home battery storage": read_costs(
                costs, "home battery storage", "lifetime"
            ),
        }
        # Insert annualized capital costs
        # lines in EUR/km/MW/a
        # transfermer, inverter, battery in EUR/MW/a
        parameters["capital_cost"] = {}

        for comp in parameters["overnight_cost"].keys():
            parameters["capital_cost"][comp] = annualize_capital_costs(
                parameters["overnight_cost"][comp],
                parameters["lifetime"][comp],
                global_settings("status2024")["interest_rate"],
            )

        parameters["capital_cost"]["battery"] = (
            parameters["capital_cost"]["battery inverter"]
            + parameters["efficiency"]["battery"]["max_hours"]
            * parameters["capital_cost"]["battery storage"]
        )

        parameters["capital_cost"]["home_battery"] = (
            parameters["capital_cost"]["home battery inverter"]
            + parameters["efficiency"]["home_battery"]["max_hours"]
            * parameters["capital_cost"]["home battery storage"]
        )

        parameters["marginal_cost"] = {
            "oil": global_settings(scenario)["fuel_costs"]["oil"]
            / read_costs(costs, "oil", "efficiency")
            + read_costs(costs, "oil", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["oil"]
            / read_costs(costs, "oil", "efficiency"),
            "other_non_renewable": global_settings(scenario)["fuel_costs"][
                "gas"
            ]
            / read_costs(costs, "OCGT", "efficiency")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["other_non_renewable"]
            / read_costs(costs, "OCGT", "efficiency"),
            "lignite": global_settings(scenario)["fuel_costs"]["lignite"]
            / read_costs(costs, "lignite", "efficiency")
            + read_costs(costs, "lignite", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["lignite"]
            / read_costs(costs, "lignite", "efficiency"),
            "coal": global_settings(scenario)["fuel_costs"]["coal"]
            / read_costs(costs, "coal", "efficiency")
            + read_costs(costs, "coal", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["coal"]
            / read_costs(costs, "coal", "efficiency"),
            "OCGT": global_settings(scenario)["fuel_costs"]["gas"]
            / read_costs(costs, "OCGT", "efficiency")
            + read_costs(costs, "OCGT", "VOM")
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["gas"]
            / read_costs(costs, "OCGT", "efficiency"),
            "nuclear": global_settings(scenario)["fuel_costs"]["nuclear"]
            / read_costs(costs, "nuclear", "efficiency")
            + read_costs(costs, "nuclear", "VOM"),
            "biomass": global_settings(scenario)["fuel_costs"]["biomass"]
            / read_costs(costs, "biomass CHP", "efficiency")
            + read_costs(costs, "biomass CHP", "VOM"),
            "wind_offshore": read_costs(costs, "offwind", "VOM"),
            "wind_onshore": read_costs(costs, "onwind", "VOM"),
            "solar": read_costs(costs, "solar", "VOM"),
        }

        parameters["annual_demand"] = {
            "households": 110.5
            * 1e6,  # MWh source: NEP 2025 V.2; figure 6, 2024
            "CTS": 111.6 * 1e6,  # MWh source: NEP 2025 V.2; figure 6, 2024
            "industry": 188.1
            * 1e6,  # MWh source: NEP 2025 V.2; figure 6, 2024
        }

    else:
        print(f"Scenario name {scenario} is not valid.")

    return parameters


# Wheter to include Russia in the gas sector or not.
INCLUDE_RU = False


def gas(scenario):
    """Returns paramaters of the gas sector for the selected scenario.

    Parameters
    ----------
    scenario : str
        Name of the scenario.

    Returns
    -------
    parameters : dict
        List of parameters of gas sector

    """

    parameters = {}

    if scenario == "eGon2035":
        costs = read_csv(2035)

        parameters = {
            "main_gas_carrier": "CH4",
            "H2_feedin_volumetric_fraction": 0.15,
        }

        # Insert effciencies in p.u.
        parameters["efficiency"] = {
            "power_to_H2": 0.6805,  # source: project internal assumption Fraunhofer ISE
            "H2_to_power": read_costs(costs, "fuel cell", "efficiency"),
            "CH4_to_H2": read_costs(costs, "SMR", "efficiency"),
            "H2_feedin": 1,
            "H2_to_CH4": read_costs(costs, "methanation", "efficiency"),
            "OCGT": read_costs(costs, "OCGT", "efficiency"),
            "central_gas_CHP": read_costs(
                costs, "central gas CHP", "efficiency"
            ),
            "central_gas_CHP_heat": read_costs(
                costs, "central gas CHP", "efficiency"
            )
            / read_costs(costs, "central gas CHP", "c_v"),
            "power_to_Heat": 0.2,  # overall efficiency (20% electrical Input converted into waste-heat); source: project internal assumption Fraunhofer ISE
            "power_to_O2": 0.04,  # O2-transfer efficiency; source:  Sayed Sadat, Modeling Regional Utilization of the electrolysers Co-Products Oxygen and Heat in Germany, 2024
        }

        # Insert overnight investment costs
        parameters["overnight_cost"] = {
            "power_to_H2_system": 452_000,  # [EUR/MW]  source: project internal assumption Fraunhofer ISE
            "power_to_H2_stack": 0.21
            * 452_000,  # [EUR/MW] source: project internal assumption Fraunhofer ISE
            "power_to_H2_OPEX": 0.03
            * 452_000,  # [EUR/MW/a]  3% of CAPEX, source: project internal assumption Fraunhofer ISE
            "H2_to_power": read_costs(costs, "fuel cell", "investment"),
            "CH4_to_H2": read_costs(costs, "SMR", "investment"),
            "H2_to_CH4": read_costs(costs, "methanation", "investment"),
            "H2_feedin": 0,
            "H2_underground": read_costs(
                costs, "hydrogen storage underground", "investment"
            ),
            "H2_overground": read_costs(
                costs, "hydrogen storage tank incl. compressor", "investment"
            ),
            "H2_pipeline": read_costs(
                costs, "H2 (g) pipeline", "investment"
            ),  # [EUR/MW/km]
            "Heat_exchanger": 25_000,  # [EUR/MW_th] cost assumption for one additional heat_exchanger; source: project internal cost assumption by Fraunhofer ISE
            "Heat_pipeline": 400_000,  # [EUR/MW/km]; average value for DN100-pipeline; source: L. Zimmermann, MODELLIERUNG DER ABWÄRMENUTZUNG VON ELEKTROLYSEUREN IN DEUTSCHLAND FÜR EINE TECHNO - ÖKONOMISCHE OPTIMIERUNG EINES SEKTOR - GEKOPPELTEN ENERGIESYSTEM, 2024
            "O2_components": 5000,  # [EUR] ; source: Sayed Sadat, Modeling Regional Utilization of the electrolysers Co-Products Oxygen and Heat in Germany, 2024
        }

        # overnight_costs for O2_pipeinecosts related to pipeline_diameter
        parameters["O2_pipeline_costs"] = {
            0.5: 500_000,  # EUR/km
            0.4: 450_000,  # EUR/km
            0.3: 400_000,  # EUR/km
            0.2: 350_000,  # EUR/km
            0.0: 300_000,  # EUR/km   (costs for any other pipeline diameter)
        }

        # Insert lifetime
        parameters["lifetime"] = {
            "power_to_H2_system": 25,  # source: project internal assumption Fraunhofer ISE
            "power_to_H2_stack": 15,  # 85000 hours ~ 15 years; source: project internal assumption Fraunhofer ISE
            "power_to_H2_OPEX": 1,  # given as OPEX/year
            "H2_to_power": read_costs(costs, "fuel cell", "lifetime"),
            "CH4_to_H2": read_costs(costs, "SMR", "lifetime"),
            "H2_to_CH4": read_costs(costs, "methanation", "lifetime"),
            "H2_feedin": read_costs(costs, "CH4 (g) pipeline", "lifetime"),
            "H2_underground": read_costs(
                costs, "hydrogen storage underground", "lifetime"
            ),
            "H2_overground": read_costs(
                costs, "hydrogen storage tank incl. compressor", "lifetime"
            ),
            "H2_pipeline": read_costs(costs, "H2 (g) pipeline", "lifetime"),
            "Heat_exchanger": 20,  # assumption based on lifetime heat_exchanger; source: E. van der Roest, R. Bol, T. Fens und A. van Wijk, „Utilisation of waste heat from PEM electrolysers - Unlocking local optimisation, 2023
            "Heat_pipeline": 20,
            "O2_components": 25,  # source: Sayed Sadat, Modeling Regional Utilization of the electrolysers Co-Products Oxygen and Heat in Germany, 2024
        }

        # Insert annualized capital costs
        parameters["capital_cost"] = {}
        parameters["O2_capital_cost"] = {}

        for comp in parameters["overnight_cost"].keys():
            parameters["capital_cost"][comp] = annualize_capital_costs(
                parameters["overnight_cost"][comp],
                parameters["lifetime"][comp],
                global_settings("eGon2035")["interest_rate"],
            )

        for diameter in parameters["O2_pipeline_costs"].keys():
            parameters["O2_capital_cost"][diameter] = annualize_capital_costs(
                parameters["O2_pipeline_costs"][diameter],
                parameters["lifetime"]["O2_components"],
                global_settings("eGon2035")["interest_rate"],
            )

        parameters["marginal_cost"] = {
            "CH4": global_settings(scenario)["fuel_costs"]["gas"]
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["gas"],
            "OCGT": read_costs(costs, "OCGT", "VOM"),
            "biogas": global_settings(scenario)["fuel_costs"]["gas"],
            "chp_gas": read_costs(costs, "central gas CHP", "VOM"),
        }

        # Insert max gas production (generator) over the year
        parameters["max_gas_generation_overtheyear"] = {
            "CH4": 36000000,  # [MWh] Netzentwicklungsplan Gas 2020–2030
            "biogas": 10000000,  # [MWh] Netzentwicklungsplan Gas 2020–2030
        }

    elif scenario == "reGon2037":
        costs = read_csv(2035)

        parameters["main_gas_carrier"] = "CH4"

        # Insert efficiencies in p.u.
        parameters["efficiency"] = {
            "power_to_H2": 0.7,  # electrolysis efficiency (LHV); source: Netzentwicklungsplan Strom 2037/2045, Version 2025, 2. Entwurf, p. 39
            "H2_to_power": read_costs(costs, "fuel cell", "efficiency"),
            "CH4_to_H2": read_costs(costs, "SMR", "efficiency"),
            "H2_to_CH4": read_costs(costs, "methanation", "efficiency"),
            "OCGT": read_costs(costs, "OCGT", "efficiency"),
            "central_gas_CHP": read_costs(
                costs, "central gas CHP", "efficiency"
            ),
            "central_gas_CHP_heat": read_costs(
                costs, "central gas CHP", "efficiency"
            )
            / read_costs(costs, "central gas CHP", "c_v"),
            # H2 power plants: CCGT at known sites, OCGT load-near (assumption after
            # NEP Strom, 2. Entwurf, p. 49; values: DEA technology data)
            "OCGT_H2": read_costs(costs, "CCGT", "efficiency"),
            "OCGT_H2_load_near": read_costs(costs, "OCGT", "efficiency"),
            # Heat link of the H2 CHP (conversions): power efficiency / c_v,
            # as the heat link of the gas CHP
            "central_H2_CHP_heat": read_costs(costs, "CCGT", "efficiency")
            / read_costs(costs, "central gas CHP", "c_v"),
            "power_to_Heat": 0.057,  # waste heat usable in district heating per electrical input; 2037 = 0.6 x 2035 + 0.4 x 2040; source: DEA Technology Data Renewable Fuels (DEA_RF), data sheets Aug 2026, sheet '80 AEC 100 MW', 'recoverable for district heating' (70 °C)
        }

        # Insert FOM in %
        parameters["FOM"] = {
            "H2_underground": read_costs(
                costs, "hydrogen storage underground", "FOM"
            ),
            "H2_overground": read_costs(
                costs, "hydrogen storage tank incl. compressor", "FOM"
            ),
            "power_to_H2_system": 3.6,  # fixed O&M, stack replacement not included; source: DEA_RF, sheet '80 AEC 100 MW'
            "power_to_H2_stack": 0,  # no fixed O&M on the stack replacement
            "H2_to_power": read_costs(costs, "fuel cell", "FOM"),
            "OCGT_H2_load_near": read_costs(costs, "OCGT", "FOM"),
            "CH4_to_H2": read_costs(costs, "SMR", "FOM"),
            "H2_to_CH4": read_costs(costs, "methanation", "FOM"),
            "H2_pipeline": read_costs(costs, "H2 (g) pipeline", "FOM"),
            "Heat_exchanger": 3,  # 3% of CAPEX
            "Heat_pipeline": 3,  # 3% of CAPEX
        }

        # Insert overnight investment costs
        parameters["overnight_cost"] = {
            "power_to_H2_system": 861_000,  # [EUR/MW] source: DEA Technology Data Renewable Fuels (DEA_RF), sheet '80 AEC 100 MW', version 0015 Aug 2026, EUR2025; 0.6 x 2035 + 0.4 x 2040
            "power_to_H2_stack": 138_000,  # [EUR/MW] stack replacement, 16.1% of system CAPEX; source: DEA_RF, sheet '80 AEC 100 MW'
            "H2_to_power": read_costs(costs, "fuel cell", "investment"),
            "OCGT_H2_load_near": read_costs(costs, "OCGT", "investment"),  # extendable load-near H2 plants, OCGT as their efficiency
            "CH4_to_H2": read_costs(costs, "SMR", "investment"),
            "H2_to_CH4": read_costs(costs, "methanation", "investment"),
            "H2_underground": read_costs(
                costs, "hydrogen storage underground", "investment"
            ),
            "H2_overground": read_costs(
                costs, "hydrogen storage tank incl. compressor", "investment"
            ),
            "H2_pipeline": read_costs(
                costs, "H2 (g) pipeline", "investment"
            ),  # [EUR/MW/km]
            "Heat_exchanger": 25_000,  # [EUR/MW_th] cost assumption for one additional heat_exchanger; source: project internal cost assumption by Fraunhofer ISE
            "Heat_pipeline": 400_000,  # [EUR/MW/km]; average value for DN100-pipeline; source: L. Zimmermann, MODELLIERUNG DER ABWÄRMENUTZUNG VON ELEKTROLYSEUREN IN DEUTSCHLAND FÜR EINE TECHNO - ÖKONOMISCHE OPTIMIERUNG EINES SEKTOR - GEKOPPELTEN ENERGIESYSTEM, 2024
        }

        # Insert lifetime
        parameters["lifetime"] = {
            "power_to_H2_system": 30,  # technical lifetime of the plant; source: DEA_RF, sheet '80 AEC 100 MW' (2035 and 2040)
            "power_to_H2_stack": 13.5,  # stack replacement every 77,200 h / 5,700 full load hours; source: DEA_RF, sheet '80 AEC 100 MW'
            "H2_to_power": read_costs(costs, "fuel cell", "lifetime"),
            "OCGT_H2_load_near": read_costs(costs, "OCGT", "lifetime"),
            "CH4_to_H2": read_costs(costs, "SMR", "lifetime"),
            "H2_to_CH4": read_costs(costs, "methanation", "lifetime"),
            "H2_underground": read_costs(
                costs, "hydrogen storage underground", "lifetime"
            ),
            "H2_overground": read_costs(
                costs, "hydrogen storage tank incl. compressor", "lifetime"
            ),
            "H2_pipeline": read_costs(costs, "H2 (g) pipeline", "lifetime"),
            "Heat_exchanger": 20,  # assumption based on lifetime heat_exchanger; source: E. van der Roest, R. Bol, T. Fens und A. van Wijk, „Utilisation of waste heat from PEM electrolysers - Unlocking local optimisation, 2023
            "Heat_pipeline": 40,  # district heating pipes; source: E. van der Roest, R. Bol, T. Fens und A. van Wijk, „Utilisation of waste heat from PEM electrolysers - Unlocking local optimisation, 2023
        }

        # Insert annualized capital costs
        parameters["capital_cost"] = {}

        for comp in parameters["overnight_cost"].keys():
            parameters["capital_cost"][comp] = annualize_capital_costs(
                parameters["overnight_cost"][comp],
                parameters["lifetime"][comp],
                global_settings(scenario)["interest_rate"],
            ) + parameters["overnight_cost"][comp] * (
                parameters["FOM"][comp] / 100
            )

        for comp in ["H2_to_power", "H2_to_CH4"]:
            parameters["capital_cost"][comp] = (
                annualize_capital_costs(
                    parameters["overnight_cost"][comp],
                    parameters["lifetime"][comp],
                    global_settings(scenario)["interest_rate"],
                )
                + parameters["overnight_cost"][comp]
                * (parameters["FOM"][comp] / 100)
            ) * parameters["efficiency"][comp]

        parameters["marginal_cost"] = {
            "CH4": global_settings(scenario)["fuel_costs"]["gas"]
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["gas"],
            "OCGT": read_costs(costs, "OCGT", "VOM"),
            "biogas": read_costs(
                costs, "biogas", "fuel"
            ),  # also the price of the biogas share of the foreign supply (gas_neighbours)
            "chp_gas": read_costs(costs, "central gas CHP", "VOM"),
            # H2 imports: NEP price formula = CH4 (NEP Strom 2037/2045, 2. Entwurf,
            # Tab. 9, p. 51: 47.6 EUR/MWh 2037, 51.0 EUR/MWh 2045)
            "H2_import": global_settings(scenario)["fuel_costs"]["gas"]
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["gas"],
            # LNG at the German terminals: natural gas + 30 % (iwd 2022), as abroad
            "LNG": 1.3
            * (
                global_settings(scenario)["fuel_costs"]["gas"]
                + global_settings(scenario)["co2_costs"]
                * global_settings(scenario)["co2_emissions"]["gas"]
            ),
        }

        # Insert max gas production (generator) over the year
        parameters["max_gas_generation_overtheyear"] = {
            "CH4": 8_760_000,  # [MWh] upper bound: 1 GWh/h x 8760 h of domestic production ("Inländische Produktion", all scenarios 2037); source: BNetzA, approval of the Szenariorahmen Gas und Wasserstoff 2025 (30 April 2025), p. 6, as in NEP Gas und Wasserstoff 2025, Tab. 3
            "biogas": 10_000_000,  # [MWh] biomethane feed-in over the year (2023: about 10.2 TWh); source: NEP Gas und Wasserstoff 2025, revised draft of 1 June 2026, chapter 5.2.2.4, p. 92
        }

        # Max hydrogen imports over the year (one limit for all H2 generators)
        parameters["max_H2_import_overtheyear"] = 23_000_000  # [MWh]
        # 21 % of the H2 demand; draft Szenariorahmen Gas/H2 2025 (1 July
        # 2024), Tab. 3, p. 12, T45-Strom* (approved as scenario 2)

        # H2 storage withdrawal (one limit for all H2_saltcavern links) and
        # injection, GWh/h HHV / 1.18 = MW LHV
        parameters["max_H2_storage_withdrawal"] = 38.4 * 1000 / 1.18  # [MW]
        parameters["max_H2_storage_injection"] = 26 * 1000 / 1.18  # [MW]
        # 36 + 2.4 in the load case "Dunkelflaute"; NEP Gas/H2 2025 (June
        # 2026), Tab. 20/21, pp. 108-110, scenario 2

        # Industrial gas demand in Germany over the year, incl. non-energy use
        # (derivation: documentation of the gas demand)
        parameters["industrial_gas_demand"] = {
            "CH4": 100_900_000,  # [MWh]
            "H2": 84_400_000,  # [MWh]
        }
        # source: approval of the Szenariorahmen Gas/H2 2025, p. 5-6; draft
        # Szenariorahmen (1 July 2024), Tab. 25/26 and 32

    elif scenario == "reGon2045":
        costs = read_csv(2045)
        interest_rate = global_settings(scenario)["interest_rate"]  # [p.u.]

        parameters["main_gas_carrier"] = "H2"

        # Insert efficiencies in p.u.
        parameters["efficiency"] = {
            "power_to_H2": 0.7,  # electrolysis efficiency (LHV); source: Netzentwicklungsplan Strom 2037/2045, Version 2025, 2. Entwurf, p. 39
            "H2_to_power": read_costs(costs, "fuel cell", "efficiency"),
            "CH4_to_H2": read_costs(costs, "SMR", "efficiency"),
            "H2_to_CH4": read_costs(costs, "methanation", "efficiency"),
            "OCGT": read_costs(costs, "OCGT", "efficiency"),
            "central_gas_CHP": read_costs(
                costs, "central gas CHP", "efficiency"
            ),
            "central_gas_CHP_heat": read_costs(
                costs, "central gas CHP", "efficiency"
            )
            / read_costs(costs, "central gas CHP", "c_v"),
            # H2 power plants: CCGT at known sites, OCGT load-near (assumption after
            # NEP Strom, 2. Entwurf, p. 49; values: DEA technology data)
            "OCGT_H2": read_costs(costs, "CCGT", "efficiency"),
            "OCGT_H2_load_near": read_costs(costs, "OCGT", "efficiency"),
            # Heat link of the H2 CHP (conversions): power efficiency / c_v,
            # as the heat link of the gas CHP
            "central_H2_CHP_heat": read_costs(costs, "CCGT", "efficiency")
            / read_costs(costs, "central gas CHP", "c_v"),
            "power_to_Heat": 0.058,  # waste heat usable in district heating per electrical input; 2045 = mean of 2040 and 2050; source: DEA Technology Data Renewable Fuels (DEA_RF), data sheets Aug 2026, sheet '80 AEC 100 MW', 'recoverable for district heating' (70 °C)
        }

        # Insert FOM in %
        parameters["FOM"] = {
            "H2_underground": read_costs(
                costs, "hydrogen storage underground", "FOM"
            ),
            "H2_overground": read_costs(
                costs, "hydrogen storage tank incl. compressor", "FOM"
            ),
            "power_to_H2_system": 2.75,  # fixed O&M, 2045 = mean 2040/2050, stack replacement not included; source: DEA_RF, sheet '80 AEC 100 MW'
            "power_to_H2_stack": 0,  # no fixed O&M on the stack replacement
            "H2_to_power": read_costs(costs, "fuel cell", "FOM"),
            "OCGT_H2_load_near": read_costs(costs, "OCGT", "FOM"),
            "CH4_to_H2": read_costs(costs, "SMR", "FOM"),
            "H2_to_CH4": read_costs(costs, "methanation", "FOM"),
            "H2_pipeline": read_costs(costs, "H2 (g) pipeline", "FOM"),
            "Heat_exchanger": 3,  # 3% of CAPEX
            "Heat_pipeline": 3,  # 3% of CAPEX
            "H2_pipeline_retrofit": read_costs(
                costs, "H2 (g) pipeline repurposed", "FOM"
            ),
        }

        # Insert overnight investment costs
        parameters["overnight_cost"] = {
            # Same source and price base as in reGon2037 (see there)
            "power_to_H2_system": 729_000,  # [EUR/MW] source: DEA Technology Data Renewable Fuels (DEA_RF), sheet '80 AEC 100 MW', version 0015 Aug 2026, EUR2025; mean of 2040 and 2050
            "power_to_H2_stack": 130_000,  # [EUR/MW] stack replacement, 17.8% of system CAPEX; source: DEA_RF, sheet '80 AEC 100 MW'
            "H2_to_power": read_costs(costs, "fuel cell", "investment"),
            "OCGT_H2_load_near": read_costs(costs, "OCGT", "investment"),  # extendable load-near H2 plants, OCGT as their efficiency
            "CH4_to_H2": read_costs(costs, "SMR", "investment"),
            "H2_to_CH4": read_costs(costs, "methanation", "investment"),
            "H2_underground": read_costs(
                costs, "hydrogen storage underground", "investment"
            ),
            "H2_overground": read_costs(
                costs, "hydrogen storage tank incl. compressor", "investment"
            ),
            "H2_pipeline": read_costs(
                costs, "H2 (g) pipeline", "investment"
            ),  # [EUR/MW/km]
            "H2_pipeline_retrofit": read_costs(
                costs, "H2 (g) pipeline repurposed", "FOM"
            ),
            "Heat_exchanger": 25_000,  # [EUR/MW_th] cost assumption for one additional heat_exchanger; source: project internal cost assumption by Fraunhofer ISE
            "Heat_pipeline": 400_000,  # [EUR/MW/km]; average value for DN100-pipeline; source: L. Zimmermann, MODELLIERUNG DER ABWÄRMENUTZUNG VON ELEKTROLYSEUREN IN DEUTSCHLAND FÜR EINE TECHNO - ÖKONOMISCHE OPTIMIERUNG EINES SEKTOR - GEKOPPELTEN ENERGIESYSTEM, 2024
        }

        # Insert lifetime
        parameters["lifetime"] = {
            "power_to_H2_system": 32.5,  # technical lifetime of the plant, 30 a (2040) / 35 a (2050); source: DEA_RF, sheet '80 AEC 100 MW'
            "power_to_H2_stack": 14.9,  # stack replacement every 82,000 h / 5,500 full load hours; source: DEA_RF, sheet '80 AEC 100 MW'
            "H2_to_power": read_costs(costs, "fuel cell", "lifetime"),
            "OCGT_H2_load_near": read_costs(costs, "OCGT", "lifetime"),
            "CH4_to_H2": read_costs(costs, "SMR", "lifetime"),
            "H2_to_CH4": read_costs(costs, "methanation", "lifetime"),
            "H2_underground": read_costs(
                costs, "hydrogen storage underground", "lifetime"
            ),
            "H2_overground": read_costs(
                costs, "hydrogen storage tank incl. compressor", "lifetime"
            ),
            "H2_pipeline": read_costs(costs, "H2 (g) pipeline", "lifetime"),
            "H2_pipeline_retrofit": read_costs(
                costs, "H2 (g) pipeline repurposed", "lifetime"
            ),
            "Heat_exchanger": 20,  # assumption based on lifetime heat_exchanger; source: E. van der Roest, R. Bol, T. Fens und A. van Wijk, „Utilisation of waste heat from PEM electrolysers - Unlocking local optimisation, 2023
            "Heat_pipeline": 40,  # district heating pipes; source: E. van der Roest et al., 2023
        }

        # Insert annualized capital costs
        parameters["capital_cost"] = {}

        for comp in parameters["overnight_cost"].keys():
            parameters["capital_cost"][comp] = annualize_capital_costs(
                parameters["overnight_cost"][comp],
                parameters["lifetime"][comp],
                interest_rate,
            ) + parameters["overnight_cost"][comp] * (
                parameters["FOM"][comp] / 100
            )

        for comp in ["H2_to_power", "H2_to_CH4"]:
            parameters["capital_cost"][comp] = (
                annualize_capital_costs(
                    parameters["overnight_cost"][comp],
                    parameters["lifetime"][comp],
                    interest_rate,
                )
                + parameters["overnight_cost"][comp]
                * (parameters["FOM"][comp] / 100)
            ) * parameters["efficiency"][comp]

        parameters["marginal_cost"] = {
            # Same formula as for reGon2037. Used for the natural gas
            # supply abroad (gas_neighbours)
            "CH4": global_settings(scenario)["fuel_costs"]["gas"]
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["gas"],
            "OCGT": read_costs(costs, "OCGT", "VOM"),
            "biogas": read_costs(
                costs, "biogas", "fuel"
            ),  # also the price of the biogas share of the foreign supply (gas_neighbours)
            "chp_gas": read_costs(costs, "central gas CHP", "VOM"),
            # H2 imports: NEP price formula = CH4 (NEP Strom 2037/2045, 2. Entwurf,
            # Tab. 9, p. 51: 47.6 EUR/MWh 2037, 51.0 EUR/MWh 2045)
            "H2_import": global_settings(scenario)["fuel_costs"]["gas"]
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["gas"],
        }

        # Insert max gas production (generator) over the year
        # No methane system in Germany in reGon2045
        parameters["max_gas_generation_overtheyear"] = {
            "CH4": 0,  # [MWh] no domestic production in 2045; source: BNetzA, approval of the Szenariorahmen Gas und Wasserstoff 2025 (30 April 2025), p. 6, as in NEP Gas und Wasserstoff 2025, Tab. 3
            "biogas": 0,  # [MWh] no biomethane feed-in (no methane grid)
        }

        # Max hydrogen imports over the year (one limit for all H2 generators)
        parameters["max_H2_import_overtheyear"] = 216_000_000  # [MWh]
        # 58 % of the H2 demand; draft Szenariorahmen Gas/H2 2025 (1 July
        # 2024), Tab. 3, p. 12, T45-Strom* (approved as scenario 2)

        # H2 storage withdrawal (one limit for all H2_saltcavern links) and
        # injection, GWh/h HHV / 1.18 = MW LHV
        parameters["max_H2_storage_withdrawal"] = 53 * 1000 / 1.18  # [MW]
        parameters["max_H2_storage_injection"] = 38 * 1000 / 1.18  # [MW]
        # NEP Gas/H2 2025 (June 2026), Tab. 34/35, pp. 139-141, scenario 2

        # Industrial gas demand in Germany over the year, incl. non-energy use
        # (derivation: documentation of the gas demand)
        parameters["industrial_gas_demand"] = {
            "CH4": 0,  # [MWh]
            "H2": 202_300_000,  # [MWh]
        }
        # source: approval of the Szenariorahmen Gas/H2 2025, p. 5-6; draft
        # Szenariorahmen (1 July 2024), Tab. 25/26 and 32

    elif scenario == "status2024":
        costs = read_csv(2025)
        parameters["main_gas_carrier"] = "CH4"

        parameters["marginal_cost"] = {
            "CH4": global_settings(scenario)["fuel_costs"]["gas"]
            + global_settings(scenario)["co2_costs"]
            * global_settings(scenario)["co2_emissions"]["gas"],
            "OCGT": read_costs(costs, "OCGT", "VOM"),
            "biogas": global_settings(scenario)["fuel_costs"]["gas"],
            "chp_gas": read_costs(costs, "central gas CHP", "VOM"),
        }
        # Insert efficiencies in p.u.
        parameters["efficiency"] = {
            "OCGT": read_costs(costs, "OCGT", "efficiency"),
            "central_gas_CHP": read_costs(
                costs, "central gas CHP", "efficiency"
            ),
            "central_gas_CHP_heat": read_costs(
                costs, "central gas CHP", "efficiency"
            )
            / read_costs(costs, "central gas CHP", "c_v"),
        }

        # Industrial gas demand in Germany over the year, incl. non-energy use
        # (derivation: documentation of the gas demand)
        parameters["industrial_gas_demand"] = {
            "CH4": 214_700_000,  # [MWh]
            "H2": 0,  # [MWh]
        }
        # source: AG Energiebilanzen, Energieverbrauch in Deutschland im
        # Jahr 2024 (June 2025), Tab. 8, p. 22 (preliminary figures)

    elif scenario == "eGon2021":
        # No gas parameters, but insert_scenarios still stores this scenario
        pass

    else:
        print(f"Scenario name {scenario} is not valid.")

    return parameters


def mobility(scenario):
    """Returns parameters of the mobility sector for the selected scenario.

    Parameters
    ----------
    scenario : str
        Name of the scenario.

    Returns
    -------
    parameters : dict
        List of parameters of mobility sector

    Notes
    -----
    For a detailed description of the parameters see module
    :mod:`egon.data.datasets.emobility.motorized_individual_travel`.
    """

    # ``rail_transport_demand`` below carries two distinct quantities,
    # deliberately kept apart:
    #
    # ``annual_demand``     the 50-Hz DRAW = what the RailTransitDemand dataset
    #                       writes as load (eGon convention: annual_demand is
    #                       the demand the model carries). status2024 = 9.7438
    #                       TWh, the sum of the data-bundle anchors (7.0
    #                       traction + 0.56 S-Bahn + 2.1838 tram/U-Bahn).
    # ``gross_rail_demand`` total rail electricity CONSUMPTION, i.e. the draw
    #                       plus the ~3.4 TWh generated inside the 16.7-Hz
    #                       traction grid, which never crosses the 50-Hz
    #                       boundary. Used ONLY as the reference for scenario
    #                       scaling, never as a level.
    #
    # The NEP reports Schiene+Bus COMBINED (no split): 14.0 TWh for 2024, of
    # which 12.74 is rail (= 10.04 traction + 0.56 + 2.18) and the ~1.26 TWh
    # remainder is bus (excluded). Futures scale by the NEP ratio
    # total(scn) / total(status2024) as a rail-growth proxy; the ratio is
    # unit-invariant, so it is the same whether taken from the gross or the
    # draw figures.
    #
    # To update from a new NEP: adjust ``nep_schiene_bus_twh`` and both
    # demands (= status2024 value * nep_schiene_bus_twh / 14.0).
    if scenario == "eGon2035":
        parameters = {
            "motorized_individual_travel": {
                "NEP C 2035": {
                    "ev_count": 15100000,
                    "bev_mini_share": 0.1589,
                    "bev_medium_share": 0.3533,
                    "bev_luxury_share": 0.1053,
                    "phev_mini_share": 0.0984,
                    "phev_medium_share": 0.2189,
                    "phev_luxury_share": 0.0652,
                    "model_parameters": {},
                }
            }
        }

    elif scenario == "reGon2037":
        # Source of total EV-numbers: NEP 2025 V.2, table.1, scenario C 2037
        parameters = {
            "motorized_individual_travel": {
                "NEP C 2037": {
                    "ev_count": 34100000,
                    "bev_mini_share": 0.1589,
                    "bev_medium_share": 0.3533,
                    "bev_luxury_share": 0.1053,
                    "phev_mini_share": 0.0984,
                    "phev_medium_share": 0.2189,
                    "phev_luxury_share": 0.0652,
                    "model_parameters": {},
                }
            },
            "rail_transport_demand": {
                # MWh, 9.7438 * 15.9 / 14
                "annual_demand": 11.0662 * 1e6,
                # MWh, 12.74 * 15.9 / 14
                "gross_rail_demand": 14.469 * 1e6,
                "nep_schiene_bus_twh": 15.9,
            },
        }

    elif scenario == "reGon2045":
        # Source of total EV-numbers: NEP 2025 V.2, table.1, scenario C 2045
        parameters = {
            "motorized_individual_travel": {
                "NEP C 2045": {
                    "ev_count": 40600000,
                    "bev_mini_share": 0.1589,
                    "bev_medium_share": 0.3533,
                    "bev_luxury_share": 0.1053,
                    "phev_mini_share": 0.0984,
                    "phev_medium_share": 0.2189,
                    "phev_luxury_share": 0.0652,
                    "model_parameters": {},
                },
            },
            "rail_transport_demand": {
                # MWh, 9.7438 * 16.9 / 14
                "annual_demand": 11.7622 * 1e6,
                # MWh, 12.74 * 16.9 / 14
                "gross_rail_demand": 15.379 * 1e6,
                "nep_schiene_bus_twh": 16.9,
            },
        }

    elif scenario == "eGon2021":
        parameters = {}

    elif scenario == "status2024":
        parameters = {
            # Source of total EV-numbers: KBA BEV+PHEV 01.01.2025
            # https://www.kba.de/SharedDocs/Downloads/DE/Pressemitteilungen/2025/pm_10_2025_bestand_01_25.pdf?__blob=publicationFile&v=2
            "motorized_individual_travel": {
                "status2024": {
                    "ev_count": 2619066,
                    "bev_mini_share": 0.1535,
                    "bev_medium_share": 0.3412,
                    "bev_luxury_share": 0.1017,
                    "phev_mini_share": 0.1038,
                    "phev_medium_share": 0.2310,
                    "phev_luxury_share": 0.0688,
                    "model_parameters": {},
                }
            },
            "rail_transport_demand": {
                "annual_demand": 9.7438 * 1e6,  # MWh, 50-Hz draw
                "gross_rail_demand": 12.74 * 1e6,  # MWh, consumption
                "nep_schiene_bus_twh": 14.0,
            },
        }

    else:
        print(f"Scenario name {scenario} is not valid.")
        parameters = dict()

    return parameters


def heat(scenario):
    """Returns paramaters of the heat sector for the selected scenario.

    Parameters
    ----------
    scenario : str
        Name of the scenario.

    Returns
    -------
    parameters : dict
        List of parameters of heat sector

    """

    if scenario == "eGon2035":
        costs = read_csv(2035)

        parameters = {
            "DE_demand_reduction_residential": 0.854314018923104,
            "DE_demand_reduction_service": 0.498286864771128,
            "DE_district_heating_share": 0.14,
        }

        # Insert efficiency in p.u.
        parameters["efficiency"] = {
            "water_tank_charger": read_costs(
                costs, "water tank charger", "efficiency"
            ),
            "water_tank_discharger": read_costs(
                costs, "water tank discharger", "efficiency"
            ),
            "central_resistive_heater": read_costs(
                costs, "central resistive heater", "efficiency"
            ),
            "central_gas_boiler": read_costs(
                costs, "central gas boiler", "efficiency"
            ),
            "rural_resistive_heater": read_costs(
                costs, "decentral resistive heater", "efficiency"
            ),
            "rural_gas_boiler": read_costs(
                costs, "decentral gas boiler", "efficiency"
            ),
        }

        # Insert overnight investment costs, in EUR/MWh
        parameters["overnight_cost"] = {
            "central_water_tank": read_costs(
                costs, "central water tank storage", "investment"
            ),
            "rural_water_tank": read_costs(
                costs, "decentral water tank storage", "investment"
            ),
        }

        # Insert lifetime
        parameters["lifetime"] = {
            "central_water_tank": read_costs(
                costs, "central water tank storage", "lifetime"
            ),
            "rural_water_tank": read_costs(
                costs, "decentral water tank storage", "lifetime"
            ),
        }

        # Insert annualized capital costs
        parameters["capital_cost"] = {}

        for comp in parameters["overnight_cost"].keys():
            parameters["capital_cost"][comp] = annualize_capital_costs(
                parameters["overnight_cost"][comp],
                parameters["lifetime"][comp],
                global_settings("eGon2035")["interest_rate"],
            )

        # Insert marginal_costs in EUR/MWh
        # marginal cost can include fuel, C02 and operation and maintenance costs
        parameters["marginal_cost"] = {
            "central_heat_pump": read_costs(
                costs, "central air-sourced heat pump", "VOM"
            ),
            "central_gas_chp": read_costs(costs, "central gas CHP", "VOM"),
            "central_gas_boiler": read_costs(
                costs, "central gas boiler", "VOM"
            ),
            "central_resistive_heater": read_costs(
                costs, "central resistive heater", "VOM"
            ),
            "geo_thermal": 2.9,  # Danish Energy Agency
            "water_tank_charger": 0,  # Danish Energy Agency
            "water_tank_discharger": 0,  # Danish Energy Agency
            "rural_heat_pump": 0,  # Danish Energy Agency, Technology Data for Individual Heating Plants
        }

    elif scenario == "reGon2037":
        costs = read_csv_interpolated(2037, 2035, 2040)

        parameters = {
            "DE_demand_residential_MWh": 660840000.0 * 0.749762683,
            # [MWh], source: Ffe-study: "Begleitstudie: Regionalisierung Gebäudewärme": 
            # table A-5 for total demand (linearly interpolated); figure 1-1 for share
            "DE_demand_service_MWh": 660840000.0 * (1 - 0.749762683),
            # [MWh], source: Ffe-study: "Begleitstudie: Regionalisierung Gebäudewärme": 
            # table A-5 for total demand (linearly interpolated); figure 1-1 for share
            "DE_district_heating_share": 0.149355365897948,
            # [%], source: Ffe-study: "Begleitstudie: Regionalisierung Gebäudewärme":
            # table A-5
            "individual_heating_shares": {
                tech: share
                for tech, share in zip(
                    INDIVIDUAL_HEATING_SHARE_TECHNOLOGIES,
                    [0.74, 0.05],
                    strict=True,
                )
            },
            # [p.u.] of the decentral heat demand per MV grid, in the order of
            # INDIVIDUAL_HEATING_SHARE_TECHNOLOGIES (heat pump, resistive
            # heater); the remaining demand is supplied by gas boilers.
            # values from source: Ffe-study: "Begleitstudie: Regionalisierung Gebäudewärme":
            # table A-5.
        }

        # Insert efficiency in p.u.
        parameters["efficiency"] = {
            "water_tank_charger": read_costs(
                costs, "water tank charger", "efficiency"
            ),
            "water_tank_discharger": read_costs(
                costs, "water tank discharger", "efficiency"
            ),
            "central_resistive_heater": read_costs(
                costs, "central resistive heater", "efficiency"
            ),
            "central_gas_boiler": read_costs(
                costs, "central gas boiler", "efficiency"
            ),
            "rural_resistive_heater": read_costs(
                costs, "decentral resistive heater", "efficiency"
            ),
            "rural_gas_boiler": read_costs(
                costs, "decentral gas boiler", "efficiency"
            ),
        }

        # Insert overnight investment costs, in EUR/MWh
        parameters["overnight_cost"] = {
            "central_water_tank": read_costs(
                costs, "central water tank storage", "investment"
            ),
            "rural_water_tank": read_costs(
                costs, "decentral water tank storage", "investment"
            ),
        }

        # Insert lifetime
        parameters["lifetime"] = {
            "central_water_tank": read_costs(
                costs, "central water tank storage", "lifetime"
            ),
            "rural_water_tank": read_costs(
                costs, "decentral water tank storage", "lifetime"
            ),
        }

        # Insert annualized capital costs
        parameters["capital_cost"] = {}

        for comp in parameters["overnight_cost"].keys():
            parameters["capital_cost"][comp] = annualize_capital_costs(
                parameters["overnight_cost"][comp],
                parameters["lifetime"][comp],
                global_settings("reGon2037")["interest_rate"],
            )

        # Insert marginal_costs in EUR/MWh
        # marginal cost can include fuel, C02 and operation and maintenance costs
        parameters["marginal_cost"] = {
            "central_heat_pump": read_costs(
                costs, "central air-sourced heat pump", "VOM"
            ),
            "central_gas_chp": read_costs(costs, "central gas CHP", "VOM"),
            "central_gas_boiler": read_costs(
                costs, "central gas boiler", "VOM"
            ),
            "central_resistive_heater": read_costs(
                costs, "central resistive heater", "VOM"
            ),
            "geo_thermal": 2.9,  # Danish Energy Agency
            "water_tank_charger": 0,  # Danish Energy Agency
            "water_tank_discharger": 0,  # Danish Energy Agency
            "rural_heat_pump": 0,  # Danish Energy Agency, Technology Data for Individual Heating Plants
            "rural_resistive_heater": 0,  # Danish Energy Agency, Technology Data for Individual Heating Plants
        }

    elif scenario == "reGon2045":
        costs = read_csv(2045)

        parameters = {
            "DE_demand_residential_MWh": 597100000.0 * 0.749762683,
            # [MWh], source: Ffe-study: "Begleitstudie: Regionalisierung Gebäudewärme": 
            # table A-5 for total demand; figure 1-1 for share
            "DE_demand_service_MWh": 597100000.0 * (1 - 0.749762683),
            # [MWh], source: Ffe-study: "Begleitstudie: Regionalisierung Gebäudewärme": 
            # table A-5 for total demand; figure 1-1 for share
            "DE_district_heating_share": 0.173337799,
            # [%], source: Ffe-study: "Begleitstudie: Regionalisierung Gebäudewärme":
            # table A-5
            "individual_heating_shares": {
                tech: share
                for tech, share in zip(
                    INDIVIDUAL_HEATING_SHARE_TECHNOLOGIES,
                    [0.94, 0.06],
                    strict=True,
                )
            },
            # [p.u.] of the decentral heat demand per MV grid, in the order of
            # INDIVIDUAL_HEATING_SHARE_TECHNOLOGIES (heat pump, resistive
            # heater).
            # values from source: Ffe-study: "Begleitstudie: Regionalisierung Gebäudewärme":
            # table A-5.
            "individual_heating_remainder": INDIVIDUAL_HEATING_SHARE_TECHNOLOGIES[-1],
            # all buildings left after the heat pumps get a resistive heater
            # instead of a gas boiler, so its share of 0.06 is not used.
            "district_heating_backup": "resistive_heater",
            # backup of each district heating grid, see
            # heat_supply.district_heating.backup_resistive_heaters_peak_gap:
            # resistive heaters cover the gap between the peak load and the
            # firm capacity instead of gas boilers. Scenarios without this
            # entry get gas boilers.
        }

        parameters["marginal_cost"] = {
            "central_heat_pump": read_costs(
                costs, "central air-sourced heat pump", "VOM"
            ),
            "central_gas_chp": read_costs(costs, "central gas CHP", "VOM"),
            "central_gas_boiler": read_costs(
                costs, "central gas boiler", "VOM"
            ),
            "central_resistive_heater": read_costs(
                costs, "central resistive heater", "VOM"
            ),
            "geo_thermal": 2.7,  # Danish Energy Agency
            "water_tank_charger": 0,  # Danish Energy Agency
            "water_tank_discharger": 0,  # Danish Energy Agency
            "rural_heat_pump": 0,  # Danish Energy Agency, Technology Data for Individual Heating Plants
            "rural_resistive_heater": 0,  # Danish Energy Agency, Technology Data for Individual Heating Plants
        }

        # Insert efficiency in p.u.
        parameters["efficiency"] = {
            "water_tank_charger": read_costs(
                costs, "water tank charger", "efficiency"
            ),
            "water_tank_discharger": read_costs(
                costs, "water tank discharger", "efficiency"
            ),
            "central_resistive_heater": read_costs(
                costs, "central resistive heater", "efficiency"
            ),
            "central_gas_boiler": read_costs(
                costs, "central gas boiler", "efficiency"
            ),
            "rural_resistive_heater": read_costs(
                costs, "decentral resistive heater", "efficiency"
            ),
            "rural_gas_boiler": read_costs(
                costs, "decentral gas boiler", "efficiency"
            ),
        }

        # Insert overnight investment costs, in EUR/MWh
        parameters["overnight_cost"] = {
            "central_water_tank": read_costs(
                costs, "central water tank storage", "investment"
            ),
            "rural_water_tank": read_costs(
                costs, "decentral water tank storage", "investment"
            ),
        }

        # Insert lifetime
        parameters["lifetime"] = {
            "central_water_tank": read_costs(
                costs, "central water tank storage", "lifetime"
            ),
            "rural_water_tank": read_costs(
                costs, "decentral water tank storage", "lifetime"
            ),
        }

        # Insert annualized capital costs
        parameters["capital_cost"] = {}

        for comp in parameters["overnight_cost"].keys():
            parameters["capital_cost"][comp] = annualize_capital_costs(
                parameters["overnight_cost"][comp],
                parameters["lifetime"][comp],
                global_settings("reGon2045")["interest_rate"],
            )

    elif scenario == "eGon2021":
        parameters = {}

    elif scenario == "status2024":
        parameters = {
            #  source: AG Energiebilanzen 2022  https://ag-energiebilanzen.de/wp-content/uploads/2023/01/AGEB_22p2_rev-1.pdf
            "DE_demand_residential_TJ": 1754.2 * 1e3
            + 407.5
            * 1e3,  # [TJ], Endenergieverbrauch Haushalte 2.1 Raumwärme + Warmwasser
            "DE_demand_service_TJ": 668.4 * 1e3
            + 44.3
            * 1e3,  # [TJ], Endenergieverbrauch GHD 3.1 Raumwärme + Warmwasser
            "DE_district_heating_share": (189760 + 38248)
            / (
                1658400 + 383300 + 567300 + 71500
            ),  # [TJ], source: AG Energiebilanzen 2019 (https://ag-energiebilanzen.de/wp-content/uploads/2021/11/bilanz19d.xlsx) # TODO status2024 needs update
        }

        costs = read_csv(2025)

        # Insert marginal_costs in EUR/MWh
        # marginal cost can include fuel, C02 and operation and maintenance costs
        parameters["marginal_cost"] = {
            "central_heat_pump": read_costs(
                costs, "central air-sourced heat pump", "VOM"
            ),
            "central_gas_chp": read_costs(costs, "central gas CHP", "VOM"),
            "central_gas_boiler": read_costs(
                costs, "central gas boiler", "VOM"
            ),
            "central_resistive_heater": read_costs(
                costs, "central resistive heater", "VOM"
            ),
            "rural_heat_pump": 0,  # Danish Energy Agency, Technology Data for Individual Heating Plants
        }

        # Insert efficiency in p.u.
        parameters["efficiency"] = {
            "central_gas_boiler": read_costs(
                costs, "central gas boiler", "efficiency"
            ),
        }

    else:
        print(f"Scenario name {scenario} is not valid.")

    return parameters
