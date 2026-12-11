"""Capture and plot matched truck-weight builds for offline review."""

from __future__ import annotations

import argparse
from contextlib import closing
from dataclasses import dataclass
import json
from math import isclose
from pathlib import Path
import sqlite3

import altair as alt
import numpy as np
import pandas as pd

from parameterization.ceud_inputs import ANNOTATIONS, ceud_input_path, read_ceud_observations
from parameterization.road_efficiencies import aggregate_atb, interpolate
from utils import (
    ConfigBundle, file_sha256, find_repo_root, load_config_bundle, load_harmonization_rules, load_yaml,
    resolve_repo_path, write_text_atomic,
)
from validation.charging_cost_comparison import verify_build_snapshot
from validation.ldv_efficiency_diagnostic import harmonised_ceud_history
from validation.notebook_figures import identified_chart

PREPARE_COMMAND = (
    "uv run python -m validation.mhdv_weight_calibration_diagnostic "
    "--pair-directory <paired snapshots> --build-root <prepared checkout>"
)
MODES = {"medium_trucks": "Medium trucks", "heavy_trucks": "Heavy trucks"}
SETTINGS = ["Proxy weights", "Calibrated weights"]


@dataclass(frozen=True)
class BuildSnapshot:
    bundle: ConfigBundle
    report: dict
    metadata: dict
    atb: pd.DataFrame
    vintages: pd.DataFrame
    projection_anchors: pd.DataFrame
    investment: pd.DataFrame
    c2a: pd.DataFrame


def _read_case(directory, root):
    inputs = {name: directory / filename for name, filename in {
        "scenario": "scenario.yaml", "report": "report.json", "database": "transport.sqlite",
        "atb": "aggregated_atb_consumption.csv", "periods": "period_consumption_evidence.csv",
        "annual": "annual_efficiency_evidence.csv",
    }.items()}
    fingerprints = {name: {"file": path.name, "sha256": file_sha256(path)}
                    for name, path in inputs.items()}
    report = json.loads(inputs["report"].read_text(encoding="utf-8"))
    bundle = load_config_bundle(inputs["scenario"], repo_root=root)
    verify_build_snapshot(bundle, inputs["database"], report)
    with closing(sqlite3.connect(inputs["database"].as_uri() + "?mode=ro", uri=True)) as connection:
        technology = pd.read_sql_query(
            "SELECT tech, category AS mode, sub_category AS powertrain FROM technology", connection,
        )
        technology = technology.loc[technology["mode"].isin(MODES)]
        investment = pd.read_sql_query(
            "SELECT region, tech, vintage, cost, units FROM cost_invest", connection,
        ).merge(technology, on="tech", validate="many_to_one")
        c2a = pd.read_sql_query("SELECT region, tech, c2a FROM capacity_to_activity", connection).merge(
            technology, on="tech", validate="many_to_one",
        )
        keys = ["region", "tech", "vintage", "input_comm", "output_comm"]
        efficiency = pd.read_sql_query(
            "SELECT region, tech, vintage, input_comm, output_comm, efficiency FROM efficiency",
            connection,
        ).merge(technology, on="tech", validate="many_to_one")

    atb = pd.read_csv(inputs["atb"], usecols=[
        "mode", "region", "powertrain", "year", "vehicle_class", "consumption_mj_per_vkm",
        "weight", "weighted_consumption",
    ]).loc[lambda frame: frame["mode"].isin(MODES) & frame.powertrain.eq("diesel")]
    atb_keys = ["region", "mode", "year"]
    if (atb.duplicated([*atb_keys, "vehicle_class"]).any() or (atb.weight < 0).any()
            or not np.allclose(atb.groupby(atb_keys).weight.sum(), 1, rtol=0, atol=1e-9)
            or not np.allclose(atb.weight * atb.consumption_mj_per_vkm, atb.weighted_consumption,
                               rtol=1e-10, atol=1e-12)):
        raise ValueError("Diesel ATB audit has invalid aggregation weights or weighted consumption")
    periods = pd.read_csv(inputs["periods"], usecols=[*keys, "mode", "powertrain", "native_intensity",
                                                      "native_unit", "efficiency", "source_year_end", "units"])
    periods = periods.loc[periods["mode"].isin(MODES) & periods.powertrain.eq("diesel")]
    actual = efficiency.loc[efficiency.powertrain.eq("diesel"), [*keys, "efficiency"]]
    aligned = periods.merge(actual, on=keys, suffixes=("", "_db"), validate="one_to_one")
    if set(periods.native_unit) != {"MJ/vkm"}:
        raise ValueError("Diesel period consumption has unexpected native units")
    if len(aligned) != len(periods) or len(aligned) != len(actual) or not np.allclose(
        aligned.efficiency, aligned.efficiency_db, rtol=1e-10, atol=1e-12,
    ):
        raise ValueError("Diesel period evidence differs from the published parameter rows")
    annual = pd.read_csv(inputs["annual"], usecols=[
        *keys, "ceud_region", "mode", "powertrain", "included_in_period", "temporal_weight",
        "native_intensity", "treatment", "consumption_index", "projection_reference_year",
        "projection_source_years",
    ]).loc[lambda rows: rows["mode"].isin(MODES) & rows.powertrain.eq("diesel") & rows.included_in_period]
    period_support = annual.assign(weighted=lambda rows: rows.temporal_weight * rows.native_intensity).groupby(
        keys, as_index=False,
    ).agg(annual_consumption=("weighted", "sum"), annual_weight=("temporal_weight", "sum"))
    reconciliation = aligned.merge(period_support, on=keys, validate="one_to_one")
    if (len(reconciliation) != len(aligned) or len(reconciliation) != len(period_support)
            or not np.allclose(reconciliation.annual_weight, 1, rtol=0, atol=1e-9)
            or not np.allclose(reconciliation.annual_consumption, reconciliation.native_intensity, rtol=1e-10)):
        raise ValueError("Annual diesel evidence does not reproduce the published-period consumption")
    indexed = annual.loc[annual.treatment.eq("CEUD_cohort_anchor_ATB_relative_projection")].copy()
    indexed["consumption"] = indexed.native_intensity / indexed.consumption_index
    indexed = indexed.rename(columns={"ceud_region": "source_region", "projection_reference_year": "year"})
    projection_anchors = []
    for (region, mode), rows in indexed.groupby(["source_region", "mode"]):
        if (rows.year.nunique() != 1 or rows.projection_source_years.nunique() != 1
                or not np.isfinite(rows.consumption).all()
                or not np.allclose(rows.consumption, rows.consumption.iloc[0], rtol=1e-10)):
            raise ValueError(f"Ambiguous diesel cohort projection anchor for {region}/{mode}")
        projection_anchors.append({
            "region": region, "mode": mode, "year": int(rows.year.iloc[0]),
            "consumption": float(rows.consumption.iloc[0]), "source_years": rows.projection_source_years.iloc[0],
        })
    if any(file_sha256(path) != fingerprints[name]["sha256"] for name, path in inputs.items()):
        raise ValueError("Build snapshot changed while being read")
    metadata = {"build": report["scenario"], "timestamp": report["timestamp_utc"],
                "inputs": fingerprints, "orchestration": report["orchestration"]}
    return BuildSnapshot(bundle, report, metadata, atb, aligned, pd.DataFrame(projection_anchors), investment, c2a)


def _matched_pair(off, on):
    controls = []
    for case in (off, on):
        model = case.bundle.scenario
        if model.efficiencies.ceud_energy_calibration:
            raise ValueError("Turn off the separate CEUD liquid-energy calibration for this comparison")
        selected = model.model_dump(exclude={"scenario", "outputs", "notebook_diagnostics"})
        selected["efficiencies"].pop("mhdv_weight_calibration")
        controls.append(selected)
    if off.bundle.scenario.efficiencies.mhdv_weight_calibration or not on.bundle.scenario.efficiencies.mhdv_weight_calibration:
        raise ValueError("The pair must contain one baseline and one enabled weight-calibration run")
    if controls[0] != controls[1]:
        raise ValueError("Paired scenario controls differ beyond the weight-calibration option")
    for key in ("paths", "sources", "parameters", "manual_inputs"):
        if off.report["config"][key] != on.report["config"][key]:
            raise ValueError(f"Paired builds differ in their captured {key}")
    for left, right, keys in (
        (off.investment, on.investment, ["region", "tech", "vintage", "units"]),
        (off.c2a, on.c2a, ["region", "tech", "c2a"]),
    ):
        if set(left[keys].itertuples(index=False, name=None)) != set(right[keys].itertuples(index=False, name=None)):
            raise ValueError("Paired builds have different investment or C2A coverage")


def _payload_sensitivity(report, c2a):
    records = []
    rows = pd.DataFrame(report["road_utilization"]["base_year_activity_calibration"])
    for row in rows.loc[rows.road_class.eq("medium_trucks")].itertuples(index=False):
        selected = c2a.loc[c2a.region.eq(row.region) & c2a["mode"].eq("medium_trucks")]
        gas = selected.loc[selected.powertrain.eq("gasoline"), "c2a"].unique()
        common = selected.loc[selected.powertrain.ne("gasoline"), "c2a"].unique()
        if len(gas) != 1 or len(common) != 1 or not 0 < min(gas[0], common[0]):
            raise ValueError(f"Cannot define a common-payload comparison for {row.region}")
        if not isclose(row.utilization * row.capacity_activity_denominator_bn, row.target_activity_bn, rel_tol=1e-10):
            raise ValueError(f"Recorded activity does not close for {row.region}")
        common_capacity = row.retained_stock_k_vehicles * common[0]
        for representation, gasoline_c2a, denominator in (
            ("Common class C2A", common[0], common_capacity),
            ("Gasoline-specific C2A", gas[0], row.capacity_activity_denominator_bn),
        ):
            utilization = row.target_activity_bn / denominator
            records.append({
                "region": row.region, "base_year": row.base_year, "representation": representation,
                "gasoline_c2a": gasoline_c2a, "utilization": utilization,
                "class_capacity_bn": denominator, "class_activity_bn": row.target_activity_bn,
                "gasoline_utilized_c2a": gasoline_c2a * utilization,
                "retained_stock_k_vehicles": row.retained_stock_k_vehicles,
            })
    return records


def capture_pair(pair_directory: Path, build_root: Path):
    """Record review frames from the two successful builds and their frozen diagnostics."""
    off, on = [_read_case(pair_directory / mode, build_root) for mode in ("off", "on")]
    _matched_pair(off, on)
    bundle = on.bundle
    anchors = on.report["efficiencies"]["mhdv_weight_calibration"]
    region_map = load_harmonization_rules(bundle, "road_stocks_and_demands")["existing_capacity"]["region_output_map"]
    rules = load_harmonization_rules(bundle, "efficiencies")
    existing_suffix = rules["existing_suffix"]
    baseline_year = bundle.scenario.periods.base_year
    atb, prepared, investment, observed, observed_inputs = [], [], [], [], []
    for name, case in zip(SETTINGS, (off, on), strict=True):
        vintage_evidence = case.vintages.assign(
            year=lambda rows: rows.source_year_end.astype(int), setting=name,
            new=lambda rows: ~rows.tech.str.endswith(existing_suffix),
        )
        prepared.append(vintage_evidence[["region", "mode", "year", "vintage", "native_intensity",
                                          "efficiency", "units", "setting", "new"]]
                        .rename(columns={"native_intensity": "consumption"}))
        investment.append(case.investment.assign(setting=name))
    period_sort = ["region", "mode", "vintage", "year"]
    if not prepared[0].drop(columns="setting").sort_values(period_sort).reset_index(drop=True).equals(
        prepared[1].drop(columns="setting").sort_values(period_sort).reset_index(drop=True),
    ):
        raise ValueError("Weight calibration changed published diesel vintage consumption or efficiency")
    atb_sort = ["region", "mode", "year", "vehicle_class"]
    if not off.atb.sort_values(atb_sort).reset_index(drop=True).equals(on.atb.sort_values(atb_sort).reset_index(drop=True)):
        raise ValueError("Weight calibration changed the ATB evidence used for published diesel vintages")
    if {(row["region"], row["mode"]) for row in anchors} != {
        (region, mode) for region in bundle.scenario.geography.regions for mode in MODES
    } or len(anchors) != len(bundle.scenario.geography.regions) * len(MODES):
        raise ValueError("Recorded diesel calibration is missing regional/class coverage")
    cohort_keys = ["region", "mode", "year", "source_years"]
    cohort = off.projection_anchors.merge(on.projection_anchors, on=cohort_keys, suffixes=("", "_on"),
                                          validate="one_to_one")
    if (len(cohort) != len(anchors) or len(cohort) != len(off.projection_anchors)
            or len(cohort) != len(on.projection_anchors)
            or not np.allclose(cohort.consumption, cohort.consumption_on, rtol=1e-10)):
        raise ValueError("Paired builds do not share one observed diesel cohort anchor per region and class")

    source_fingerprints = [
        {resolve_repo_path(build_root, entry["path"]): entry["sha256"]
         for entry in case.report["efficiencies"]["input_evidence"]}
        for case in (off, on)
    ]
    for region in bundle.scenario.geography.regions:
        path = ceud_input_path(bundle, region)
        checksum = file_sha256(path)
        if any(index.get(path) != checksum for index in source_fingerprints):
            raise ValueError(f"CEUD observations do not match both build reports: {region}")
        observations = read_ceud_observations(bundle, region).drop(columns=ANNOTATIONS)
        if file_sha256(path) != checksum:
            raise ValueError(f"CEUD observations changed while being read: {region}")
        observed_inputs.append({"region": region, "path": path.relative_to(build_root).as_posix(), "sha256": checksum})
        for mode in MODES:
            matched = harmonised_ceud_history(bundle, observations, mode)
            observed.append(matched.loc[matched.powertrain.eq("diesel"), ["year", "value", "index_reference_status"]]
                            .rename(columns={"value": "consumption"}).assign(region=region, mode=mode))
    for row in anchors:
        region, mode = row["region"], row["mode"]
        recorded = cohort.loc[cohort.region.eq(region) & cohort["mode"].eq(mode)]
        if (len(recorded) != 1 or int(recorded.year.iloc[0]) != row["reference_year"]
                or not isclose(recorded.consumption.iloc[0], row["target_mj_per_vkm"], rel_tol=1e-9)
                or json.loads(recorded.source_years.iloc[0]) != row["cohort_years"]):
            raise ValueError(f"Fit target differs from production cohort anchor for {region}/{mode}")
        diesel = off.atb.loc[off.atb.region.eq(region) & off.atb["mode"].eq(mode)]
        expected = diesel.vehicle_class.map(row["baseline_weights"])
        if not np.allclose(diesel.weight, expected, rtol=0, atol=1e-9):
            raise ValueError(f"A paired build did not retain proxy weights for {region}/{mode}")
        for setting, prefix in zip(SETTINGS, ("baseline", "calibrated"), strict=True):
            aggregated = aggregate_atb(diesel, row[f"{prefix}_weights"], tolerance=rules["tolerances"]["weight_sum"])
            curve = aggregated.groupby("year", as_index=False).weighted_consumption.sum().rename(
                columns={"weighted_consumption": "consumption"},
            )
            rate = interpolate(curve, row["reference_year"], "consumption")
            if not isclose(rate, row[f"{prefix}_mj_per_vkm"], rel_tol=1e-9):
                raise ValueError(f"ATB aggregate anchor differs from build audit for {region}/{mode}/{setting}")
            atb.append(curve.assign(region=region, mode=mode, setting=setting))

    def records(frames):
        return pd.concat(frames, ignore_index=True).to_dict("records")

    return {
        "version": 3,
        "metadata": {
            "builds": {"off": off.metadata, "on": on.metadata}, "ceud_observations": observed_inputs,
            "prepare_command": PREPARE_COMMAND, "base_year": baseline_year,
            "trajectory": bundle.scenario.efficiencies.atb_trajectory,
            "ceud_edition": bundle.scenario.sources.selections["nrcan_ceud_transport_provincial"].year,
            "ceud_beyond_observed": bundle.scenario.sources.nrcan_ceud_beyond_observed,
            "investment_currency": bundle.scenario.economics.cost_reference_currency,
            "investment_dollar_year": bundle.scenario.economics.cost_reference_year,
            "region_output_map": region_map,
            "cohort_evidence": "Stock-weighted CEUD cohort anchor verified against both published builds' annual evidence",
            "atb_evidence": "Raw fitted curves use the recorded native vocation rates and reported fitted weights",
            "prepared_diesel_periods_equal": len(prepared[0]),
        },
        "frames": {"anchors": anchors, "cohort": cohort[[*cohort_keys, "consumption"]].to_dict("records"),
                   "atb": records(atb), "prepared": records(prepared),
                   "investment": records(investment), "observed": records(observed),
                   "payload": _payload_sensitivity(off.report, off.c2a)},
    }


def capture_path(root):
    paths = load_yaml(root / "config/paths.yaml")
    return resolve_repo_path(root, paths["artifacts"]["mhdv_weight_calibration_diagnostic"]["path"])


def load_diagnostic(*, repo_root=None):
    """Read a complete paired capture. Notebook execution never prepares one."""
    path = capture_path((repo_root or find_repo_root()).resolve())
    if not path.is_file():
        raise FileNotFoundError(f"Missing paired truck-weight evidence. Prepare it with `{PREPARE_COMMAND}`.")
    payload = json.loads(path.read_text(encoding="utf-8"))
    expected = {"anchors", "cohort", "atb", "prepared", "investment", "observed", "payload"}
    if payload.get("version") != 3 or set(payload.get("frames", {})) != expected:
        raise ValueError(f"Incompatible truck-weight evidence. Refresh it with `{PREPARE_COMMAND}`.")
    return payload["metadata"], {name: pd.DataFrame(rows) for name, rows in payload["frames"].items()}


def comparison_regions(regions):
    """Order the published examples first, followed by the other captured regions."""
    preferred = {"ON": 0, "QC": 1, "BCT": 2}
    return sorted(set(regions), key=lambda region: (preferred.get(region, 3), region))


def bridge_region_groups(regions):
    """Split regions into readable groups of two or three for the bridge."""
    remaining = comparison_regions(regions)
    groups = {}
    while remaining:
        size = 2 if len(remaining) in {2, 4} else 3
        group, remaining = remaining[:size], remaining[size:]
        groups[" · ".join(group)] = group
    return groups


def diesel_bridge_chart(metadata, frames, *, regions=("ON", "QC", "BCT")):
    """Show the two ATB aggregates beside the shared diesel vintage trajectory."""
    region_map = metadata["region_output_map"]
    source_regions = {region_map.get(region, region): region for region in regions}
    lines = ["NRCan CEUD fleet-year proxy", "Raw ATB aggregate", "Prepared vintage trajectory"]
    markers = ["Proxy ATB point", "Fitted ATB point", "CEUD cohort anchor", "Prepared model vintage"]
    observations = frames["observed"].loc[lambda rows: rows.region.isin(regions)].assign(
        setting="CEUD evidence", line=lines[0], segment="fleet-year",
    )
    raw = frames["atb"].loc[lambda rows: rows.region.isin(regions)].assign(
        line=lines[1], segment="raw", marker=lambda rows: rows.setting.map(dict(zip(SETTINGS, markers[:2], strict=True))),
    )
    prepared = frames["prepared"].loc[lambda rows: rows.region.isin(source_regions) & rows.setting.eq(SETTINGS[0])].assign(
        region=lambda rows: rows.region.map(source_regions), setting="Prepared vintages (both runs)", line=lines[2],
        segment=lambda rows: rows.new.map({False: "existing", True: "new"}), marker=markers[3],
        vintage_type=lambda rows: rows.new.map({False: "Existing vintage (E)", True: "New vintage (N)"}),
    )
    cohort = frames["cohort"].loc[lambda rows: rows.region.isin(regions)].assign(
        setting="CEUD evidence", marker=markers[2],
    )
    fields = ["region", "mode", "setting", "year", "consumption", "line", "segment",
              "marker", "vintage_type", "vintage", "source_years"]
    data = pd.concat([observations, raw, prepared, cohort], ignore_index=True).reindex(columns=fields)
    data["truck_class"] = data["mode"].map(MODES)
    settings = ["CEUD evidence", *SETTINGS, "Prepared vintages (both runs)"]
    color = alt.Color(
        "setting:N", title="Weights / source", sort=settings,
        scale=alt.Scale(domain=settings, range=["#747474", "#0848b2", "#007c3e", "#242424"]),
        legend=alt.Legend(orient="right", symbolType="stroke", symbolSize=320, symbolStrokeWidth=3,
                          labelLimit=215),
    )
    x = alt.X("year:Q", title="Source or evaluation year", scale=alt.Scale(zero=False, nice=False, padding=9),
              axis=alt.Axis(format="d", tickMinStep=5, tickCount=6))
    y = alt.Y("consumption:Q", title="MJ per vehicle-km", scale=alt.Scale(zero=False))
    tooltip = [alt.Tooltip("region:N", title="Region"), alt.Tooltip("truck_class:N", title="Truck class"),
               alt.Tooltip("setting:N", title="Weights / source"), alt.Tooltip("year:O", title="Year"),
               alt.Tooltip("consumption:Q", title="MJ/vehicle-km", format=".3f")]
    base = alt.Chart(data).encode(x=x, y=y, color=color)
    trajectories = base.transform_filter("isValid(datum.line)").mark_line(strokeWidth=2).encode(
        detail="segment:N", order="year:Q",
        strokeDash=alt.StrokeDash(
            "line:N", title="Trajectory / line evidence", sort=lines,
            scale=alt.Scale(domain=lines, range=[[2, 3], [6, 3], [1, 0]]),
            legend=alt.Legend(orient="right", symbolType="stroke", symbolSize=440, symbolStrokeWidth=2.5,
                              labelLimit=215),
        ),
        tooltip=[*tooltip, alt.Tooltip("line:N", title="Trajectory")],
    )
    points = base.transform_filter("isValid(datum.marker)").mark_point(
        filled=True, stroke="white", strokeWidth=.6, opacity=1,
    ).encode(
        shape=alt.Shape(
            "marker:N", title="Period / anchor evidence", sort=markers,
            scale=alt.Scale(domain=markers, range=["circle", "cross", "triangle-up", "diamond"]),
            legend=alt.Legend(orient="right", labelLimit=215),
        ),
        size=alt.condition(alt.datum.marker == markers[2], alt.value(135), alt.value(58)),
        tooltip=[*tooltip, alt.Tooltip("marker:N", title="Evidence"), alt.Tooltip("vintage:O", title="Model vintage"),
                 alt.Tooltip("vintage_type:N", title="Vintage type"), alt.Tooltip("source_years:N", title="Cohort years")],
    )
    chart = (trajectories + points).properties(width=300, height=190).facet(
        row=alt.Row("region:N", title=None, sort=list(regions), header=alt.Header(labelAngle=0, labelFontSize=12)),
        column=alt.Column("truck_class:N", title=None, sort=list(MODES.values()), header=alt.Header(labelFontSize=13)),
        spacing=16,
    ).resolve_scale(y="independent")
    return identified_chart(
        chart, "mhdv-weight-calibration-diesel", "Diesel consumption · CEUD, raw ATB aggregates and prepared vintages",
    )


def _calibration_heatmap(data, *, column_title, units, baseline_units, value_format, color_limit, cell_width,
                         stacked=False):
    """Show the signed change in the colored half and the baseline in the neutral half."""
    regions = comparison_regions(data.region)
    height = 36
    # Vega scales custom point paths by half the square root of size. With
    # size four these vertices are the pixel coordinates of a cell triangle.
    left, top = -cell_width / 2 + .5, -height / 2 + .5
    right, bottom = -left, -top
    triangle = f"M{left},{top} L{right},{bottom} H{left} Z"
    panels = []
    for mode, truck_class in MODES.items():
        selected = data.loc[data["mode"].eq(mode)]
        columns = selected.column.drop_duplicates().tolist()
        base = alt.Chart(selected).encode(
            x=alt.X("column:N", title=column_title, sort=columns, axis=alt.Axis(labelAngle=0, labelLimit=cell_width + 4)),
            y=alt.Y("region:N", title=None, sort=regions),
        )
        hover = [
            alt.Tooltip("region:N", title="Region"), alt.Tooltip("column:N", title=column_title),
            alt.Tooltip("before:Q", title=f"Before ({baseline_units})", format=".2f"),
            alt.Tooltip("after:Q", title=f"After ({baseline_units})", format=".2f"),
            alt.Tooltip("change:Q", title=units, format=value_format),
        ]
        tiles = base.mark_rect(fill="#f2f2f2", stroke="white", strokeWidth=1).encode(tooltip=hover)
        delta = base.transform_filter("isValid(datum.change)").mark_point(
            filled=True, opacity=1, size=4, shape=triangle,
        ).encode(
            color=alt.Color(
                "change:Q", title=units,
                scale=alt.Scale(domain=[-color_limit, 0, color_limit], range=["#704091", "#fcfcfc", "#006e62"]),
                legend=alt.Legend(orient="top", direction="horizontal", format=value_format),
            ),
            tooltip=hover,
        )
        baseline = base.mark_text(dx=cell_width * .17, dy=-8, fontSize=10, color="#41474d").encode(
            text="baseline_label:N", tooltip=hover,
        )
        labels = base.transform_filter("isValid(datum.change)").mark_text(
            dx=-cell_width * .17, dy=8, fontSize=11, fontWeight="bold",
        ).encode(
            text="change_label:N", tooltip=hover,
            color=alt.condition(
                f"abs(datum.change) > {color_limit * .57}", alt.value("white"), alt.value("#202020"),
            ),
        )
        panels.append((tiles + delta + baseline + labels).properties(
            width=alt.Step(cell_width), height=alt.Step(height), title=truck_class,
        ))
    layout = alt.vconcat if stacked else alt.hconcat
    return layout(*panels, spacing=14).resolve_scale(color="shared")


def weight_transfer_rows(anchors):
    """Aggregate medium-truck vocations by weight class and retain named heavy vocations."""
    records = []
    for fit in anchors.itertuples(index=False):
        for vocation, baseline in fit.baseline_weights.items():
            fields = vocation.split()
            if fit.mode == "medium_trucks":
                group = "2/2b" if fields[1] in {"2", "2b"} else fields[1]
            else:
                group = "Sleeper" if "Sleeper" in fields else fields[2]
            records.append({
                "region": fit.region, "mode": fit.mode, "column": group,
                "before": 100 * baseline, "after": 100 * fit.calibrated_weights[vocation],
            })
    rows = pd.DataFrame(records).groupby(["region", "mode", "column"], as_index=False, sort=False).sum()
    if not np.allclose(rows.groupby(["region", "mode"])[["before", "after"]].sum(), 100, rtol=0, atol=1e-8):
        raise ValueError("Truck weight heatmap rows do not sum to 100 percent")
    column_order = {name: index for index, name in enumerate(
        ["2/2b", "3", "4", "5", "6", "7", "Sleeper", "Regional", "Drayage"],
    )}
    return rows.sort_values(["column", "region"], key=lambda values: values.map(column_order)
                            if values.name == "column" else values, kind="stable")


def weight_transfer_heatmap(data):
    values = data.assign(
        change=lambda rows: rows.after - rows.before,
        baseline_label=lambda rows: rows.before.map(lambda value: f"{value:.1f}"),
        change_label=lambda rows: rows.change.map(lambda value: f"{value:+.1f}" if abs(value) >= .05 else "0.0"),
    )
    return _calibration_heatmap(
        values, column_title="Weight class or vocation", units="Change (pp)", baseline_units="%",
        value_format="+.1f", color_limit=100, cell_width=70,
    )


def investment_heatmap(metadata, frames, *, vintage):
    """Compare relative investment changes by region and powertrain at one model vintage."""
    output_to_source = {output: source for source, output in metadata["region_output_map"].items()}
    regions = comparison_regions(frames["anchors"].region)
    selected = frames["investment"].loc[lambda rows: rows.vintage.eq(vintage)].copy()
    selected["region"] = selected.region.replace(output_to_source)
    labels = {"diesel": "Diesel", "gasoline": "Gasoline", "hev": "HEV", "phev": "PHEV",
              "bev": "BEV", "cng": "CNG", "fcev": "FCEV"}
    categories = selected.powertrain.unique().tolist()
    order = [fuel for fuel in labels if fuel in categories] + sorted(set(categories) - labels.keys())
    data = selected.pivot(index=["region", "mode", "powertrain"], columns="setting", values="cost").reindex(
        index=pd.MultiIndex.from_product([regions, MODES, order], names=["region", "mode", "powertrain"]),
        columns=SETTINGS,
    ).rename(columns=dict(zip(SETTINGS, ["before", "after"], strict=True))).reset_index()
    complete = data.before.notna() & data.after.notna()
    data["change"] = data.after / data.before.where(data.before.gt(0)) - 1
    if data.loc[complete, "change"].isna().any():
        raise ValueError("Cannot compare relative costs with a missing or nonpositive baseline")
    data["column"] = data.powertrain.map(lambda fuel: labels.get(fuel, fuel.upper()))
    data["baseline_label"] = data.before.map(lambda value: f"{value:,.1f}" if pd.notna(value) else "—")
    data["change_label"] = data.change.map(lambda value: f"{value:+.1%}" if abs(value) >= .0005 else "0.0%")
    color_limit = max(.05, float(data.change.abs().max())) if complete.any() else .05
    unit = f"M {metadata['investment_dollar_year']} {metadata['investment_currency']} / thousand vehicles"
    chart = _calibration_heatmap(
        data, column_title="Powertrain", units="Change (%)", baseline_units=unit,
        value_format="+.1%", color_limit=color_limit, cell_width=84, stacked=True,
    ).properties(
        title=alt.TitleParams(text="Truck investment", subtitle=f"Baseline cost in {unit}")
    )
    return identified_chart(
        chart, "mhdv-weight-calibration-investment", f"Truck investment · {vintage} model vintage",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pair-directory", type=Path, required=True,
                        help="Directory containing off/ and on/ successful build snapshots")
    parser.add_argument("--build-root", type=Path, required=True,
                        help="Checkout with the matching prepared registered sources and configuration")
    args = parser.parse_args()
    result = capture_pair(args.pair_directory.resolve(), args.build_root.resolve())
    destination = capture_path(find_repo_root())
    write_text_atomic(json.dumps(result, indent=2, allow_nan=False) + "\n", destination)
    print(destination)


if __name__ == "__main__":
    main()
