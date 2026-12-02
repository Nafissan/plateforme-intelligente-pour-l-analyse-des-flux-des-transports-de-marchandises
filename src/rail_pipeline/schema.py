"""Catalogue des tables silver : clé de chaque table et source dont elle provient."""
from __future__ import annotations

from rail_pipeline import silver_modes, silver_regional, silver_technique
from rail_pipeline.silver_transform import LEVELS

TABLE_SOURCES: dict[str, tuple[str, ...]] = {
    **{name: ("rail_annuel",) for name, _ in LEVELS.values()},
    **{name: ("rail_origine", "rail_destination") for name in
       ("region_total", "region_type", "region_groupe_nst", "region_nst", "flux_od")},
    "region_flux": ("rail_flux_region",), "region_flux_nst": ("rail_flux_region",),
    "technique": ("rail_technique",), "conditionnement": ("rail_technique",),
    "mode_region": ("tkm_modes",),
}
TABLE_KEYS: dict[str, list[str]] = {
    **{name: keys for name, keys in LEVELS.values()},
    **silver_regional.KEYS, **silver_technique.KEYS, **silver_modes.KEYS,
}
assert set(TABLE_SOURCES) == set(TABLE_KEYS)
