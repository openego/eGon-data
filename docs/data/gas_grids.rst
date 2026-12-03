In the gas sector, only the transport grids are represented: the methane
(CH4) transmission grid and the hydrogen (H2) core network. Both are modeled
as PyPSA *links* between *buses* of the carriers ``CH4`` and ``H2_grid``, with a
fixed capacity and without losses. The target scenarios follow
the official network planning: the Netzentwicklungsplan Gas und Wasserstoff
2025 [NEP_GasH2_2025]_ has priority, and it refines the approved hydrogen
core network (Wasserstoff-Kernnetz) of the FNB Gas [Kernnetz]_.

Scenarios
~~~~~~~~~

The status quo scenario represents the observed system with a reduced depth.
The target scenarios use the same methods with the planning data of their
year:

.. list-table:: Gas grids per scenario
   :widths: 16 28 28 28
   :header-rows: 1

   * - Scenario
     - CH4 grid in Germany
     - H2 grid in Germany
     - Gas grids abroad
   * - status2024
     - one CH4 bus for Germany (no pipelines)
     - none
     - none
   * - reGon2037
     - SciGRID_gas
     - Kernnetz and NEP measures commissioned until 2037
     - one CH4 bus per country (TYNDP 2024), H2 buses at the border points
       of the NEP
   * - reGon2045
     - none
     - Kernnetz and additional sections 2045 of the NEP
     - one CH4 bus per country (TYNDP 2024) without pipelines to Germany,
       H2 buses at the border points of the NEP

The implementation is detailed in :py:mod:`gas_grid <egon.data.datasets.gas_grid>`,
:py:mod:`hydrogen_etrago.bus <egon.data.datasets.hydrogen_etrago.bus>`,
:py:mod:`hydrogen_etrago.h2_grid <egon.data.datasets.hydrogen_etrago.h2_grid>`,
:py:mod:`hydrogen_etrago.nep2025 <egon.data.datasets.hydrogen_etrago.nep2025>`
and :py:mod:`gas_neighbours <egon.data.datasets.gas_neighbours>`.

**Planning data.** The published Excel files (Kernnetz lists of the FNB Gas,
annexes of the NEP Gas und Wasserstoff and of its Szenariorahmen,
consultation list of the Bundesnetzagentur, TYNDP 2024) are read unchanged
from the data bundle (folders ``hydrogen_network``, ``NEP/NEP_gas_H2`` and
``gas_data``) and downloaded from their source if they are missing there. The
tables that the NEP only publishes in its PDF are read from
``NEP/NEP_gas_H2/NEP_Gas_H2_2025_tables.xlsx`` of the data bundle (one sheet
per table, with its source). Where the NEP Gas und Wasserstoff and the NEP
Strom differ, the NEP Strom (scenario C) is followed, as the electricity
sector of the target scenarios is based on it.

**Energy basis.** The NEP Gas und Wasserstoff gives capacities on the higher
heating value (Brennwert). The hydrogen side of the model uses the lower
heating value, so the hydrogen values of the NEP are divided by 1.18
[SR_GasH2_2025]_. The methane side keeps the basis of its sources: the
infrastructure is on the higher heating value, the demand on the lower one.

Methane grid
~~~~~~~~~~~~

The methane grid is based on the SciGRID_gas data model [SciGRID_gas]_
(IGGIELGN data set). The nodes of the German grid are CH4 buses, the
pipelines are bidirectional links. Their capacity is derived from the
diameter of the pipelines with the classification of [Kunz]_. The length of
the links is given in km.

**Status quo (status2024).** Germany is one CH4 bus without pipelines. It is
supplied by a slack generator (see the gas supply section).

**Pipelines converted to hydrogen (reGon2037).** The methane grid keeps the
pipelines that the Kernnetz lists of the FNB Gas and the NEP convert to
hydrogen. The methane distribution network of 2037 is not known, and
removing the converted pipelines from the methane grid would cut off CH4
buses with their demand and supply. The converted pipelines are part of the
hydrogen grid as well, as ``H2_grid`` links parallel to the methane
pipelines.

**No methane in Germany (reGon2045).** Germany has no methane system: no
CH4 buses, pipelines, production, stores or industrial demand. This is a model assumption for scenario 2; the methane network 2045
of the NEP Gas und Wasserstoff 2025 (Anhang 5) is modeled for scenario 3.
Biomethane is not modeled in 2045. Abroad, the CH4 buses and the pipelines
between them remain.

**Not modeled.** The methane expansion measures of the NEP up to 2037 are
mostly pressure regulation and metering stations, reconnections and system
separations, below the resolution of SciGRID_gas.

Hydrogen grid
~~~~~~~~~~~~~

**Hydrogen core network (reGon2037, reGon2045).** The pipelines come from
the Kernnetz lists of the FNB Gas of 10 December 2024 [Kernnetz]_ (new
builds, conversions of CH4 pipelines and pipelines of further operators,
e.g. Gasnetz Hamburg). The approved pipelines are always part of the network
and are not extendable. The NEP drops three Kernnetz measures (Anhang 2) but replaces
each of them by another measure on nearly the same route (e.g. H2-201
Überackern-Haiming for KLN001-01), so they are kept as proxies of their
replacements. The commissioning year of the NEP (Anlage 1b; the latest date
of the NEP measures of a Kernnetz measure, assigned by Tabelle 11,
Tabelle 13 and Anhang 9) replaces the one of the list where the NEP gives
it. A pipeline is only part of a scenario if it is commissioned by the year
of the scenario. The costs come from the investment of the list or, if not
given, from the specific costs of a new H2 pipeline.

**Pipeline capacity.** The capacity of a pipeline follows from its nominal
diameter (DN) and design pressure (DP). It is scaled from the design
capacities of the hydraulic simulations of the European gas TSOs for the
European Hydrogen Backbone [EHB2021]_ (13 GW for DN 1200 at 80 bar, 1.2 GW
for DN 500 at 50 bar): linear in the pressure and with a power of the
diameter fitted to these two points. Where the lists give no DN or DP, DN
400 and 70 bar are assumed.

**Nodes.** The end points of the pipelines are named places, located with
the node list ``hydrogen_network/h2_grid_nodes.csv`` of the data bundle. The
list holds the end points of the Kernnetz lists of 10 December 2024, the
end points of the NEP measures and sections of scenario 2 (see below), the
intermediate nodes of split pipelines, the border points of the NEP and the
sites of the hydrogen imports and of the LNG terminals (see the gas supply
section). Places that the node list of eGon-data lacked are located at the
coordinates of the municipality or of the site (OpenStreetMap); a different
spelling of a listed place (e.g. "Legden" for "Ledgen") or a place whose node
is already listed ("Gernsheim" for "Gernsheim-Süd", "Steinfeld" for
"Schlootdamm/Steinfeld", "Berlin-Lichterfelde" for "Osdorfer Straße",
"Hallendorf" for "Salzgitter", where the Kernnetz pipeline from Peine ends) gets
the coordinates of that node; "Burghausen" and "Willstätt" get those of the
neighbouring Kernnetz nodes "Lengthal" and "Eckartsweier", and the LNG
terminal "Mukran" those of "Lubmin", where its connecting pipeline joins the
transmission grid. Every place of the list is an ``H2_grid`` bus in both target
scenarios, with or without a pipeline in the scenario year; places with two
names but the same coordinates (e.g. "Hittistetten" and "Hittistetten
(Senden)") are one bus. An ``H2_grid`` bus without a pipeline is supplied
locally (see electrolysis in the gas supply section). Some pipelines are split at intermediate nodes following the detailed
map of the FNB Gas; length and investment of a split pipeline are shared
between its parts in proportion to their straight distance.

**Isolated parts.** Some parts of the network are not connected to the rest
by any placed pipeline. Every named place is located on its own, and a part
stays apart when the NEP names the end of a measure by a place that is not a
node of the Kernnetz lists (e.g. "Bochum-Westpark" next to "Bochum",
"Oberpframmern" next to "Wolfersberg"), when the connecting pipelines lie
within one place (Gasnetz Hamburg, see "Hydrogen measures not placed"), or
when neither the lists nor the NEP name the connection of a measure (e.g.
Perl-Besch, Dernbach-Bendorf, Weißenhorn). They are planned pipelines as
well, so each of these parts is connected by a straight pipeline from its bus
closest to the rest of the network to the nearest bus there, with the
capacity of its largest pipeline and the commissioning year of its first one
(assumption). Parts that a neighbouring country can supply (e.g. Freiburg via
Fessenheim) keep that connection only; a cross-border point for exports only
does not count.

**Hydrogen measures of the NEP up to 2037.** The NEP adds measures beyond
the Kernnetz (Anlage 3 of [NEP_GasH2_2025]_). Used are the ones of the
modeling result 2037 of scenario 2, on which the network 2045 of the NEP
builds: the network proposal (criteria H2(4) and H2(6)) and the measures of
scenario 2 that are not part of the proposal (criterion H2(5)). A measure is
part of a scenario from its commissioning year: the date of the consultation
list of the Bundesnetzagentur [BNetzA_IBN2026]_ where given, otherwise
12/2036 as stated by the NEP. The NEP gives neither length nor DN/DP of these
measures, so they are assumed:

* *Length*: Tabelle 29 of the NEP where given; for H2-233 (the former
  Kernnetz measure KLU121-01) the FNB Gas application list of 22 July 2024;
  otherwise the straight line times the median ratio of the length to the
  straight line of the sections of Anhang 6.
* *DN/DP*: the SciGRID_gas pipelines along the route for long measures,
  otherwise the median of the conversions of Anhang 6 (DN 600 / 70 bar from
  15 km, DN 400 / 70 bar below).

Measures within one place and measures without published end points are
not placed (see "Hydrogen measures not placed").

**Placing the NEP sections.** A section of the NEP becomes a link between
the ``H2_grid`` buses of its end points. A section whose
end points fall on the same bus lies within one node and is not inserted,
nor is a section whose buses are more than twice its length (plus 5 km)
apart. Like the Kernnetz pipelines, the sections are given (not extendable);
as the NEP publishes no investment, they have the specific costs of a new H2
pipeline.

**Hydrogen network 2045 (reGon2045).** In addition, the sections of the NEP
beyond the modeling result 2037 are inserted (Anhang 6, the sections of
scenario 2, ``NEP_SCENARIO_2045`` in
:py:mod:`nep2025 <egon.data.datasets.hydrogen_etrago.nep2025>`). The Kernnetz measures
that are not part of the network 2045 of scenario 2 are removed, and the
Delta-Rhine-Corridor gets the diameter of scenario 2 (Tabelle 37).

**Other H2 buses.** In reGon2037, ``H2`` buses are created at the CH4
buses that are more than 10 km from every ``H2_grid`` bus, to couple these CH4 nodes to the hydrogen sector
(methanation, SMR, local electrolysis); they have no Voronoi area and get no
industrial hydrogen demand. ``H2_saltcavern``
buses represent the salt cavern storage potential and are connected to the
nearest ``H2_grid`` bus (see the gas stores section).

Hydrogen measures not placed
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The hydrogen grid is built between the named places of the node list, one
bus per place. A measure whose two end points are one node, or which has no
published end points, is not a link between two buses and is not inserted:

.. list-table:: Hydrogen measures not inserted
   :widths: 48 32 20
   :header-rows: 1

   * - Measures
     - Reason
     - Scenarios
   * - Kernnetz lists: KLN066-01 Milzau - Milzau 1, KLN085-01 Amelsbüren
       Kanalkreuzung Nord - Süd, KLN101-01 Leuna Süd - Leuna Süd 1,
       KLU102-01 Wedringen - Wedringen, AND026-01 and AND027-01 Esslingen,
       AND029-01 Altbach, AND030-01 to AND040-01 Hamburg Süd, AND042-01 to
       AND044-01 Hamburg Mitte, AND113-01 Merkenich - Merkenich (Rhein)
     - start and end are the same place, or two names of one node
     - reGon2037, reGon2045
   * - NEP Anlage 3: H2-1213 Brunen 1 - Brunen 2, H2-1220 Alsdorf, H2-202
       Jettingen-Scheppach, H2-204 and H2-207 Moosburg, H2-212 Weißenhorn,
       H2-225 Bendorf - Bendorf Süd, H2-247 Neuss
     - within one place
     - reGon2037, reGon2045
   * - NEP Anlage 3: H2-214 and H2-215 (Isarschiene Ost and West)
     - no end points published
     - reGon2037, reGon2045
   * - NEP Anhang 6: A6-37 Epe, A6-45 and A6-50 Finsing, A6-51 Gernsheim,
       A6-55 Herne, A6-77 Gröben, A6-84, A6-85 and A6-124 Ochtrup, A6-102
       Büttgen, A6-133 and A6-134 Ueldener Haar, A6-152 Olpe, A6-158
       Biemenhorst, A6-159 Hövel, A6-186 Wilhelmshaven
     - within one place
     - reGon2045
   * - NEP Anhang 6: A6-149 (Isarschiene Ost)
     - no end points published
     - reGon2045
   * - NEP Anhang 6: A6-31 Burghausen - Schnaitsee (4.1 km), A6-109
       Fröndenberg - Holzwickede (2.0 km), A6-165 Broichweiden - Stolberg
       (0.1 km), A6-192 Marl - Oer Erkenschwick (0.7 km)
     - the nodes of the two places are more than twice the length of the
       section plus 5 km apart: the section lies at one of the places
     - reGon2045

Where such a measure is the only pipeline of a place, the place is an
``H2_grid`` bus without a pipeline (e.g. Büttgen and Fröndenberg in
reGon2045). The Hamburg network is represented by the pipelines
Hamburg Süd - Mitte - Ost and its connection to the rest of the network (see
"Isolated parts"). Compressor stations of the Kernnetz lists (KVS000-01, KVS003-01,
KVS007-01, AND119-01) and of the NEP (H2-2114, H2-2116, H2-2119, H2-2152,
H2-3201) are not modeled.

Grids abroad and cross-border capacities
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Abroad, the target scenarios have one CH4 bus per neighbouring country (AT,
BE, CH, CZ, DK, FR, GB, LU, NL, NO, PL, SE; RU is optional). The
cross-border capacities of the methane grid come from the TYNDP 2024 of
ENTSOG, Annex C1 "Natural Gas Infrastructure Capacities" [TYNDP2024_gas]_
(cross-border points, level "ADVANCED", interpolated between 2030, 2040 and
2050 to the year of the scenario). Annex C1 gives the capacity per
direction; its nodes of single pipelines (BBL, Yamal, Interconnector) count to
their country. Each border has the larger capacity of its two directions and
is limited to each of them by ``p_max_pu`` and ``p_min_pu``, as the hydrogen
border links. The capacity of a border is distributed evenly over the
pipelines crossing it; in reGon2045 no pipeline crosses the German border.
The borders DK-SE and AT-CH, which Annex C1 does not list, have the same
capacity in both directions from SciGRID_gas.

The hydrogen grid is connected abroad at the cross-border points (GÜP) of
the NEP [NEP_GasH2_2025]_, each by one link from the ``H2_grid`` bus at the
border to the hydrogen bus of the country (PyPSA-Eur). The link has the
larger of the entry (import) and exit (export) capacity of scenario 2 and is
limited to each of them by direction: in 2037 the entry of Tabelle 22
(including the additional entry for the "Dunkelflaute" balance) and the exit
of the transit test (Tabelle 31), in 2045 the entry and exit of Tabelle 36.
A border point of two countries is split: AquaDuctus ("Norway/UK" in the
NEP) equally between NO and GB; Dornum/Emden is assigned to NO. The hydrogen
buses of countries without a border point are removed. The imports at the
border points are described in the gas supply section.

The implementation abroad is detailed in :py:mod:`gas_neighbours.gas_scenarios
<egon.data.datasets.gas_neighbours.gas_scenarios>` and
:py:mod:`hydrogen_etrago.h2_grid <egon.data.datasets.hydrogen_etrago.h2_grid>`.
