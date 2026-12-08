"""Fit truck cost aggregation weights to the existing diesel cohort anchor."""

from __future__ import annotations

import logging
from math import isclose, isfinite
import re

import pandas as pd

from parameterization.road_efficiencies import RoadEfficiencyEvidence, interpolate


LOGGER = logging.getLogger(__name__)
TRUCK_MODES = ("medium_trucks", "heavy_trucks")


def fit_weight_transfer(
    prior: dict[str, float], consumption: dict[str, float], target: float, *, tolerance: float,
) -> dict:
    """Minimize the share moved to attain the target or its nearest feasible value."""
    if (
        not prior or prior.keys() != consumption.keys()
        or any(not isfinite(weight) or weight < 0 for weight in prior.values())
        or not isclose(sum(prior.values()), 1, rel_tol=0, abs_tol=tolerance)
        or any(not isfinite(rate) or rate <= 0 for rate in consumption.values())
        or not isfinite(target) or target <= 0
    ):
        raise ValueError("Invalid truck weight calibration inputs")
    baseline = sum(prior[key] * consumption[key] for key in prior)
    weights = prior.copy()
    direction = 1 if target >= baseline else -1
    score = {key: direction * rate for key, rate in consumption.items()}
    receiver = max(prior, key=lambda key: (score[key], prior[key], key))
    remaining = abs(target - baseline)
    # With only a simplex constraint, the best receiver has room for all
    # donors. Exhausting donors with the largest gain per unit moved first
    # minimizes half the L1 distance from the prior.
    for donor in sorted(prior, key=lambda key: (score[key], -prior[key], key)):
        gain = score[receiver] - score[donor]
        if remaining <= tolerance or gain <= 0:
            break
        transfer = min(weights[donor], remaining / gain)
        weights[donor] -= transfer
        weights[receiver] += transfer
        remaining -= transfer * gain
    calibrated = sum(weights[key] * consumption[key] for key in prior)
    residual = calibrated - target
    return {
        "status": "matched" if abs(residual) <= tolerance else "unreachable",
        "baseline_mj_per_vkm": baseline,
        "calibrated_mj_per_vkm": calibrated,
        "target_mj_per_vkm": target,
        "residual_mj_per_vkm": residual,
        "transferred_share": sum(abs(weights[key] - prior[key]) for key in prior) / 2,
        "calibrated_weights": weights,
    }


def calibrate_mhdv_weights(
    evidence: RoadEfficiencyEvidence, atb_audit: pd.DataFrame, stock_components: dict,
    *, medium_class_pattern: str,
) -> list[dict]:
    """Reweight the unmodified ATB aggregate at its actual projection reference."""
    rules = evidence.rules
    diesel = rules["mhdv_fleet_baseline"]["reference_fuel"]
    selected = atb_audit.loc[atb_audit["mode"].isin(TRUCK_MODES) & atb_audit.powertrain.eq(diesel)]
    pattern = re.compile(medium_class_pattern)
    fits = []
    for (region, mode), rows in selected.groupby(["region", "mode"], sort=True):
        anchor = evidence.projection_anchor(region, mode, diesel)
        reference = anchor["atb_reference_year"]
        prior = {}
        rates = {}
        groups = {}
        for vocation, series in rows.groupby("vehicle_class", sort=True):
            prior[vocation] = float(series.weight.iloc[0])
            rates[vocation] = interpolate(series, reference, "consumption_mj_per_vkm")
            group = vocation
            if mode == "medium_trucks":
                match = pattern.match(vocation)
                if match is None:
                    raise ValueError(f"No medium-truck weight class for {vocation}")
                group = match[1]
            groups.setdefault(group, []).append(vocation)
        # Medium fits move weight between GVWR classes and retain the reviewed
        # equal vocation split within each class. Heavy fits use each vocation.
        class_prior = {group: sum(prior[v] for v in vocations) for group, vocations in groups.items()}
        class_rates = {group: sum(rates[v] for v in vocations) / len(vocations) for group, vocations in groups.items()}
        fit = fit_weight_transfer(
            class_prior, class_rates, anchor["native_intensity"], tolerance=rules["tolerances"]["weight_sum"],
        )
        class_weights = fit.pop("calibrated_weights")
        fit["calibrated_weights"] = {
            vocation: class_weights[group] / len(vocations)
            for group, vocations in groups.items() for vocation in vocations
        }
        output_region = rules["region_output_map"].get(region, region)
        contributing_stock = evidence.cohort_stock.loc[
            evidence.cohort_stock.region.eq(output_region)
            & evidence.cohort_stock.road_class.eq(mode)
            & evidence.cohort_stock.powertrain.eq(anchor["stock_powertrain"])
            & evidence.cohort_stock.vintage_year.isin(anchor["included_years"])
        ]
        sources = sorted({
            source for key in contributing_stock[["region", "tech", "vintage"]].itertuples(index=False, name=None)
            for source in stock_components[key]
        })
        fits.append({
            "region": region, "mode": mode, "base_year": evidence.base_year, "reference_year": reference,
            "cohort_years": anchor["included_years"], "cohort_weights": anchor["weights"],
            "stock_sources": sources,
            "trajectory": str(rows.trajectory.iloc[0]), "baseline_weights": prior, **fit,
        })
        if fit["status"] == "unreachable":
            LOGGER.warning("Truck weight calibration %s/%s could not reach %.6f MJ/km; residual %.6f MJ/km",
                           region, mode, fit["target_mj_per_vkm"], fit["residual_mj_per_vkm"])
    LOGGER.info("Prepared %d minimum-transfer diesel truck weight fits", len(fits))
    return fits
