"""Sanity check validation rules for eGon data quality."""

from .demandregio import DemandRegioScenarioDemand  # noqa: F401
from .mit_charging import (  # noqa: F401
    MitBandReachable,
    MitBusByLevel,
    MitDeficitWithinBattery,
    MitDiagnostics,
    MitEventDeliverable,
    MitEventArrayReferences,
    MitEventArrayTotal,
    MitEventArrayUseCase,
    MitFallbackDistance,
    MitImportCounts,
    MitLinkParams,
    MitLocationAssigned,
    MitLocationOccupancy,
    MitLowflexPair,
    MitModelComponents,
    MitModelEnergy,
    MitOrphans,
    MitScenarioCoverage,
    MitStoreBand,
    MitTechData,
    MitTotalEnergy,
    MitTransmissionModels,
    MitVoltageLevel,
)
from .residential_electricity import (  # noqa: F401
    ResidentialElectricityAnnualSum,
    ResidentialElectricityHhRefinement,
)

# Auto-generate __all__ from imported names (excludes private/module names)
__all__ = [
    name
    for name in dir()
    if not name.startswith("_") and isinstance(globals()[name], type)
]
