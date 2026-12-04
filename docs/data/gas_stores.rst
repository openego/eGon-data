Methane stores
~~~~~~~~~~~~~~

Methane is stored in underground storage sites and in the grid (line pack).
Both are PyPSA *stores* with an invariable capacity. The status quo scenario
(one CH4 bus for Germany) has no methane stores.

**Underground storage in Germany.** The sites of SciGRID_gas [SciGRID_gas]_
in operation in the scenario year, with their working gas volume (the sites
without a volume in SciGRID_gas share the rest of the German total of GIE,
2021). The cavern sites of the site list of the INES study [INES2022]_
(Anhang 1) are converted to hydrogen stores (see below) and are not methane
stores; Bad Lauchstädt, which has both, counts as a cavern site. The pore
storage sites and the anonymous entries of SciGRID_gas stay methane stores.
reGon2045 has no methane stores, as it has no methane system in Germany.

**Line pack.** The line pack of the whole German grid [Bna]_ is distributed
equally over the German CH4 buses. reGon2045 has no methane grid in Germany
and so no line pack.

**Abroad**, the methane storage capacities per country come from SciGRID_gas.

The implementation is detailed in :py:mod:`ch4_storages <egon.data.datasets.ch4_storages>`.

Hydrogen stores
~~~~~~~~~~~~~~~

Hydrogen is stored in steel tanks (``H2_overground``, at every ``H2_grid`` and
``H2`` bus, not limited) and in salt caverns (``H2_underground``). Both are
extendable PyPSA *stores* with costs from the technology data [technoData]_.
The status quo scenario has no hydrogen stores.

The salt cavern potential lies at the intersection of the substations and the
salt structures suitable for caverns of the InSpEE-DS study [BGR]_; it is the
upper limit of the store (``e_nom_max``) at an ``H2_saltcavern`` bus, which is
connected to the nearest ``H2_grid`` bus. The potential is not reduced by the
methane caverns converted to hydrogen.

**Converted methane caverns.** The volume of the methane caverns (see above)
is stored as hydrogen in a not extendable
``H2_underground`` store at the ``H2_saltcavern`` bus of its area: the
methane working gas of the site times the ratio of the working gas energy of
the German caverns with hydrogen to that with natural gas, both on the lower
heating value ([INES2022]_, Tabelle 44). It shares the link to the grid with
the potential of new caverns at that bus (see below).

The link to the grid is extendable from zero, without a limit of its own, at
the cost of a hydrogen pipeline of its length [technoData]_. The withdrawal
of all links together is limited to the storage capacity of
scenario 2 of the NEP Gas und Wasserstoff 2025 [NEP_GasH2_2025]_ (Tabellen 20,
21, 34 and 35), including the additional withdrawal of the load case
"Dunkelflaute", on the lower heating value: the gas parameter
``max_H2_storage_withdrawal``, one limit for Germany. The injection of each
link is limited to the ratio of injection to withdrawal in the NEP
(``p_max_pu``). The NEP gives no working gas volume, so beyond the converted
caverns the volume of the stores is left to the optimisation within the
potential.

The implementation is detailed in :py:mod:`hydrogen_etrago.storage
<egon.data.datasets.hydrogen_etrago.storage>`.
