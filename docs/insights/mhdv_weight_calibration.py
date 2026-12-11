"""Recorded truck-weight calibration and medium-truck gasoline payload diagnostics."""

import marimo

__generated_with = "0.24.0"
app = marimo.App(width="full")


@app.cell
def _():
    import altair as alt
    import marimo as mo
    import pandas as pd

    from validation.ldv_efficiency_diagnostic import (
        COHORT, composition_view_settings, load_diagnostic as load_incumbent_diagnostic,
        production_trajectory_data,
    )
    from validation.mhdv_weight_calibration_diagnostic import (
        PREPARE_COMMAND, bridge_region_groups, diesel_bridge_chart, investment_heatmap, load_diagnostic,
        weight_transfer_heatmap, weight_transfer_rows,
    )
    from validation.notebook_figures import identified_chart, source_legend_style, source_markdown

    def chart_ui(chart, figure_id, title):
        return mo.ui.altair_chart(identified_chart(chart, figure_id, title), chart_selection=False, legend_selection=False)

    def range_label(value):
        return str(value).upper()

    def range_color(field, values):
        colors = {"GASOLINE": "#bb5566", "DIESEL": "#4477aa"}
        domain = [value for value in colors if value in set(values)]
        return alt.Color(field + ":N", title="Powertrain / range", sort=domain,
                         scale=alt.Scale(domain=domain, range=[colors[value] for value in domain]),
                         legend=alt.Legend(orient="right", labelLimit=250))

    return (
        COHORT, PREPARE_COMMAND, alt, bridge_region_groups, chart_ui, composition_view_settings, diesel_bridge_chart,
        investment_heatmap, weight_transfer_heatmap, weight_transfer_rows,
        load_diagnostic, load_incumbent_diagnostic, mo, pd, production_trajectory_data,
        range_color, range_label, source_legend_style, source_markdown,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    # How do medium- and heavy-truck aggregation weights affect model parameters?

    A paired scenario build changes only the optional diesel-anchor weight fit.
    This notebook compares the truck weights, diesel consumption and investment
    costs, then examines the separate medium-truck gasoline payload assumption.
    Opening the notebook reads recorded evidence.
    """)
    return


@app.cell
def _(load_incumbent_diagnostic, composition_view_settings, mo):
    from validation.notebook_evidence import prepare_command

    try:
        diagnostic = load_incumbent_diagnostic()
    except (FileNotFoundError, ValueError) as error:
        mo.stop(True, mo.callout(f"{error}\n\nTo refresh the incumbent figure, run `{prepare_command()}`.", kind="warn"))
    composition_view = composition_view_settings(diagnostic.bundle)
    return composition_view, diagnostic


@app.cell(hide_code=True)
def medium_truck_incumbent_comparison(
    alt, chart_ui, COHORT, composition_view, diagnostic, mo, pd, production_trajectory_data, range_color, range_label,
    source_legend_style, source_markdown,
):
    bridge = diagnostic.frames["bridge"]
    rows = bridge.loc[bridge.vehicle_group.eq("Medium trucks") & bridge.atb_class.eq(COHORT)
                      & bridge.powertrain.isin(["gasoline", "diesel"]) & bridge.units.eq("MJ/vkm")]
    history = rows.loc[rows.series.str.startswith("CEUD ") & rows.calibration_observation.eq(True)].assign(
        series="NRCan CEUD fleet-year proxy")
    trajectory = production_trajectory_data(rows.loc[rows.stage.eq("Indexed bridge")])
    solid = trajectory["solid"].assign(series="Production trajectory", segment=lambda frame: frame.existing)
    indexing = trajectory["indexing"].assign(series="NLR ATB indexing")
    prepared = trajectory["periods"].assign(series="Prepared model vintage")
    anchors = trajectory["anchors"].assign(series="NRCan CEUD cohort anchor")

    fields = ["vehicle_group", "atb_class", "powertrain", "series", "year", "value", "units", "vintage",
              "source_year_start", "source_year_end", "segment"]
    region = diagnostic.summary["region"]
    plot = pd.concat([history, solid, indexing, anchors, prepared], ignore_index=True)[fields].assign(region=region)
    plot["powertrain"] = plot.powertrain.map(range_label)
    data = alt.Data(values=plot.astype(object).where(plot.notna(), None).to_dict("records"))
    fuel = range_color("powertrain", plot.powertrain).title("Fuel").legend(
        alt.Legend(symbolType="stroke", symbolStrokeWidth=2.3, symbolSize=350))
    base = alt.Chart(data).encode(
        x=alt.X("year:Q", title="Source or evaluation year", scale=alt.Scale(zero=False, nice=False, padding=8),
                axis=alt.Axis(format="d", tickMinStep=5)),
        y=alt.Y("value:Q", title="Energy consumption (MJ/vehicle-km)", scale=alt.Scale(zero=False)),
        color=fuel,
        tooltip=[alt.Tooltip("powertrain:N", title="Fuel"), alt.Tooltip("series:N", title="Evidence"),
                 alt.Tooltip("year:Q", title="Source or evaluation year", format="d"),
                 alt.Tooltip("value:Q", title="Consumption (MJ/vehicle-km)", format=".3f"),
                 alt.Tooltip("vintage:O", title="Model vintage"),
                 alt.Tooltip("source_year_start:O", title="First contributing year"),
                 alt.Tooltip("source_year_end:O", title="Last contributing year")],
    )
    line_patterns = {"Production trajectory": [], "NLR ATB indexing": [6, 4], "NRCan CEUD fleet-year proxy": [2, 3]}
    line_styles = list(line_patterns)
    lines = base.transform_filter(alt.FieldOneOfPredicate(field="series", oneOf=line_styles)).mark_line(
        strokeWidth=2.2).encode(
        detail=["powertrain:N", "segment:N"], order="year:Q",
        strokeDash=alt.StrokeDash("series:N", title="Trajectory / line evidence", sort=line_styles,
                                 scale=alt.Scale(domain=line_styles, range=list(line_patterns.values())),
                                 legend=alt.Legend(symbolType="stroke", symbolStrokeWidth=3, symbolSize=500,
                                                   labelFontStyle=source_legend_style())),
    )
    point_types = ["Prepared model vintage", "NRCan CEUD cohort anchor"]
    points = base.transform_filter(alt.FieldOneOfPredicate(field="series", oneOf=point_types)).mark_point(
        filled=True, opacity=.95, stroke="white", strokeWidth=.8).encode(
        shape=alt.Shape("series:N", title="Period / anchor evidence", sort=point_types,
                        scale=alt.Scale(domain=point_types, range=["diamond", "triangle-up"]),
                        legend=alt.Legend(labelFontStyle=source_legend_style())),
        size=alt.condition(alt.datum.series == "NRCan CEUD cohort anchor", alt.value(185), alt.value(65)),
    )
    boundary = alt.Chart().mark_rule(color="#9299a1", strokeWidth=1, strokeDash=[4, 4]).encode(
        x=alt.datum(diagnostic.summary["base_year"]))
    chart = alt.layer(boundary, lines, points, data=data).resolve_legend(
        strokeDash="independent", shape="independent", color="shared",
    ).properties(
        width=composition_view["line_plot_width"], height=290,
    )
    title = f"{region} medium trucks · Gasoline and diesel consumption"
    mo.vstack([
        mo.md(source_markdown("""
        ## How do medium-truck gasoline and diesel incumbents compare?

        Dotted lines show annual NRCan CEUD fleet consumption converted to MJ per
        vehicle-km with each fuel's heating value. Solid lines connect prepared
        vintage values (diamonds). Dashed lines connect the stock-weighted CEUD
        anchors (triangles) to the first later new-vintage value, using the NLR ATB
        diesel improvement index for both fuels. Historical diamonds sit at the
        last contributing source year and future diamonds at the model's evaluation
        year. The grey rule marks the base year. Hover over a diamond for its model
        vintage.

        A greater share of Class 2b–3 trucks in the gasoline fleet could help explain
        lower energy per vehicle-km. The fleet series leaves payload and weight-class
        mix by fuel unobserved. Freight service efficiency also depends on the
        tonnes carried per vehicle.
        """)),
        chart_ui(chart, "ldv-eff-8-medium-trucks-incumbents-mj-vkm", title),
    ])
    return



@app.cell
def _(PREPARE_COMMAND, mo):
    refresh = mo.ui.run_button(label="Reload paired build evidence")
    mo.vstack([refresh, mo.accordion({"How to prepare paired evidence": mo.md(f"""
    Use an offline checkout with the registered inputs. Run matched scenarios
    serially, with `efficiencies.mhdv_weight_calibration` off and on and
    `efficiencies.ceud_energy_calibration` off in both. Give the scenarios distinct
    database, validation report and log paths. For each case, run
    `uv run python src/build_transport.py --scenario <case.yaml>` from the build
    checkout. After each successful build, preserve the files below in the
    pair directory's `off` or `on` subdirectory before building the other case.

    | Snapshot name | Source |
    | --- | --- |
    | `scenario.yaml` | The exact scenario used for the run |
    | `report.json` | Configured scenario validation report |
    | `transport.sqlite` | Published scenario database |
    | `aggregated_atb_consumption.csv` | `inputs/1_interim/efficiencies/aggregated_atb_consumption.csv` |
    | `period_consumption_evidence.csv` | `inputs/1_interim/efficiencies/period_consumption_evidence.csv` |
    | `annual_efficiency_evidence.csv` | `inputs/1_interim/efficiencies/annual_efficiency_evidence.csv` |

    The three interim paths follow `efficiencies_interim` in `config/paths.yaml`.
    Run `{PREPARE_COMMAND}` from the notebook checkout. The build root is the
    checkout where the matched scenarios prepared the selected CEUD edition.
    """)})])
    return (refresh,)


@app.cell
def _(load_diagnostic, mo, refresh):
    refresh.value
    try:
        metadata, frames = load_diagnostic()
    except (FileNotFoundError, ValueError) as error:
        mo.stop(True, mo.callout(str(error), kind="warn"))
    return frames, metadata


@app.cell(hide_code=True)
def regional_weight_transfer(chart_ui, frames, mo, weight_transfer_heatmap, weight_transfer_rows):
    weight_change_rows = weight_transfer_rows(frames["anchors"])
    ontario_heavier = weight_change_rows.loc[
        weight_change_rows.region.eq("ON") & weight_change_rows["mode"].eq("medium_trucks")
        & weight_change_rows.column.isin(["6", "7"]), ["before", "after"],
    ]
    local_evidence = ""
    if not ontario_heavier.empty:
        heavier_summary = ontario_heavier.sum()
        local_evidence = f"Ontario Classes 6–7 account for {heavier_summary['before']:.1f}% of the proxy mix and {heavier_summary['after']:.1f}% of the fitted mix."

    mo.vstack([
        mo.md("""
        ## Where does the fitted weight go?

        The neutral upper half shows the proxy share in percent. The colored
        lower half shows the change in percentage points. Truck vocations are
        summed within each medium-truck weight class. The heavy-truck panel
        shows changes by vocation. Each region's changes sum to zero within
        its truck class before rounding.
        """),
        chart_ui(weight_transfer_heatmap(weight_change_rows), "mhdv-weight-calibration-shares",
                 "Where does the fitted weight go?"),
        mo.md(f"""
        {local_evidence}
        The repository's [payload evidence](../assumptions.md#medium_truck_gasoline_payload)
        found that Classes 6–7 accounted for 28.2% of diesel distance among
        Class 2b–7 single-unit U.S. business-use trucks. This gives a U.S.
        benchmark for the fitted share. [U.S. VIUS public-use file](https://www.census.gov/data/datasets/2021/econ/vius/2021-vius-puf.html)

        Estimate diesel distance shares by weight class and vocation from
        Canadian fuel-specific registrations and odometer or fleet records.
        Use acquisition shares for purchase costs. Compare the resulting
        aggregate consumption with CEUD and report the gap. Adjust shares
        within independently supported ranges and test any duty-cycle
        correction against a separate sample.
        """),
    ])
    return


@app.cell
def _(bridge_region_groups, frames, mo):
    groups = bridge_region_groups(frames["anchors"].region)
    bridge_regions = mo.ui.dropdown(groups, value=next(iter(groups)), label="Regions in the diesel comparison")
    mo.vstack([
        mo.md("""
        ## How closely does the raw ATB aggregate match the CEUD anchor?

        The triangle marks the stock-weighted CEUD cohort anchor used in the
        weight fit. The raw ATB curves use source years. The blue circles mark
        proxy weights and the green crosses mark fitted weights. Diamonds
        mark prepared vintages at their last contributing or evaluation year.
        Both builds use the same production diesel vintages.
        """),
        bridge_regions,
    ])
    return (bridge_regions,)


@app.cell
def _(frames, mo):
    regions = sorted(frames["anchors"].region.unique())
    region_control = mo.ui.dropdown(regions, value="ON" if "ON" in regions else regions[0],
                                    label="Region for fit and gasoline payload detail")
    region_control
    return (region_control,)


@app.cell(hide_code=True)
def _(bridge_regions, diesel_bridge_chart, frames, metadata, mo):
    diesel_chart = diesel_bridge_chart(metadata, frames, regions=bridge_regions.value)
    bridge_reference = ", ".join(map(str, sorted(frames["cohort"].year.unique())))
    mo.vstack([
        mo.md(f"ATB {metadata['trajectory']} · CEUD {metadata['ceud_edition']} edition · {bridge_reference} cohort reference · {metadata['base_year']} model base year"),
        mo.ui.altair_chart(diesel_chart, chart_selection=False, legend_selection=False),
    ])
    return


@app.cell(hide_code=True)
def _(frames, mo, pd, region_control):
    fit_rows = frames["anchors"].loc[frames["anchors"].region.eq(region_control.value)]
    summary = fit_rows[["mode", "reference_year", "target_mj_per_vkm", "baseline_mj_per_vkm",
                        "calibrated_mj_per_vkm", "residual_mj_per_vkm", "status"]].rename(columns={
        "mode": "Truck class", "reference_year": "ATB reference year", "target_mj_per_vkm": "CEUD cohort (MJ/vehicle-km)",
        "baseline_mj_per_vkm": "Proxy ATB (MJ/vehicle-km)",
        "calibrated_mj_per_vkm": "Calibrated ATB (MJ/vehicle-km)",
        "residual_mj_per_vkm": "Fit minus CEUD (MJ/vehicle-km)", "status": "Fit outcome",
    })
    mode_labels = {"medium_trucks": "Medium trucks", "heavy_trucks": "Heavy trucks"}
    summary["Truck class"] = summary["Truck class"].map(mode_labels)
    summary = summary.round(3)
    weights = pd.DataFrame([
        {"Truck class": mode_labels[row.mode], "ATB vocation": name,
         "Proxy share (%)": 100 * weight,
         "Calibrated share (%)": 100 * row.calibrated_weights[name],
         "Change (percentage points)": 100 * (row.calibrated_weights[name] - weight)}
        for row in fit_rows.itertuples(index=False)
        for name, weight in row.baseline_weights.items()
    ]).round(3)
    mo.vstack([
        mo.md("When the CEUD anchor falls outside the feasible ATB range, the table shows the remaining gap."),
        mo.ui.table(summary, selection=None, show_column_summaries=False),
        mo.accordion({"Shares by ATB vocation": mo.ui.table(weights, selection=None, show_column_summaries=False)}),
    ])
    return


@app.cell
def _(frames, mo):
    vintages = sorted(int(year) for year in frames["investment"].vintage.unique())
    investment_vintage = mo.ui.dropdown(vintages, value=vintages[0], label="Model vintage")
    mo.vstack([
        mo.md("""
        ## How does the revised mix change investment cost?

        The neutral upper half gives the baseline investment cost. The
        colored lower half shows the percentage change. Hover over a cell
        for the fitted cost. Dashes indicate missing powertrains.
        """),
        investment_vintage,
    ])
    return (investment_vintage,)


@app.cell(hide_code=True)
def _(frames, investment_heatmap, investment_vintage, metadata, mo):
    investment_chart = investment_heatmap(metadata, frames, vintage=investment_vintage.value)
    mo.ui.altair_chart(investment_chart, chart_selection=False, legend_selection=False)
    return


@app.cell(hide_code=True)
def _(alt, chart_ui, frames, metadata, mo, region_control):
    payload_region = metadata["region_output_map"].get(region_control.value, region_control.value)
    payload_rows = frames["payload"].loc[frames["payload"].region.eq(payload_region)].set_index("representation")
    columns = {
        "gasoline_c2a": "Gasoline full-use C2A",
        "class_capacity_bn": "Fleet service capacity at full use",
        "utilization": "Class utilization factor",
        "gasoline_utilized_c2a": "Gasoline service capacity at fitted use",
        "class_activity_bn": "Fitted total class activity",
    }
    common_values = payload_rows.loc["Common class C2A", list(columns)]
    change = (payload_rows.loc["Gasoline-specific C2A", list(columns)] /
              common_values.where(common_values.ne(0)) - 1).astype(float)
    changes = change.rename(index=columns).rename("change").rename_axis("metric").reset_index()
    bar = alt.Chart(changes).mark_bar().encode(
        x=alt.X("change:Q", title="Change from common C2A", axis=alt.Axis(format="+.0%")),
        y=alt.Y("metric:N", title=None, sort=list(columns.values()), axis=alt.Axis(labelLimit=260)),
        color=alt.condition(alt.datum.change > 0, alt.value("#007e80"), alt.value("#7054a0")),
        tooltip=[alt.Tooltip("metric:N", title="Quantity"), alt.Tooltip("change:Q", title="Change", format="+.2%")],
    )
    zero = alt.Chart().mark_rule(color="#777").encode(x=alt.datum(0))
    labels = alt.Chart(changes).encode(
        x=alt.datum(0), y=alt.Y("metric:N", sort=list(columns.values())),
        text=alt.Text("change:Q", format="+.1%"),
    )
    increases = labels.transform_filter("datum.change > 0").mark_text(align="right", dx=-5)
    decreases = labels.transform_filter("datum.change <= 0").mark_text(align="left", dx=5)
    payload_chart = (bar + zero + increases + decreases).properties(width=480, height=160)
    values = payload_rows[list(columns)].transpose()
    values.index = [
        "Gasoline full-use C2A (bn tonne-km per thousand trucks/yr)",
        "Class full-use service capacity (bn tonne-km/yr)",
        "Class utilization factor (%)",
        "Gasoline service capacity at fitted use (bn tonne-km per thousand trucks/yr)",
        "Fitted class activity (bn tonne-km/yr)",
    ]
    values.iloc[2] *= 100
    values = values.round(4).rename_axis("Quantity").reset_index()
    mo.vstack([
        mo.md(f"""
        ## How does gasoline payload affect service capacity and utilization?

        Capacity-to-activity (C2A) is annual service capacity per thousand
        vehicles at full utilization.
        This {region_control.value} comparison holds retained physical medium-truck
        stock and the {metadata["base_year"]} class activity target fixed. The
        common-C2A case applies the class default to gasoline trucks. The
        published gasoline-specific case applies the payload proxy. A reduction
        in full-use service capacity raises the utilization factor required to
        serve the same class activity. The gasoline capacity at fitted use
        reflects both changes. Utilization is a class-level fit.
        """),
        chart_ui(payload_chart, "mhdv-weight-calibration-payload",
                 f"{region_control.value} medium trucks · Gasoline payload sensitivity ({metadata['base_year']})"),
        mo.ui.table(values, selection=None, show_column_summaries=False),
        mo.accordion({"Matched build identities and source evidence": mo.json(metadata)}),
    ])
    return


if __name__ == "__main__":
    app.run()
