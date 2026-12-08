"""Native scenario publication and real registered-source lifecycle checks."""
from dataclasses import replace
from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import sys

import pandas as pd
import pytest
import yaml

import build_transport
from fetching.vehicle_population import registered_requests, validate_source
from utils import file_sha256, load_config_bundle, load_harmonization_rules, resolve_artifact_path, resolve_input_path
from validation.sqlite_compare import compare_scenario_databases


ROOT = Path(__file__).resolve().parents[1]
SCENARIO = "config/scenarios/validation_opening_periods.yaml"


def small_database(path, value):
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("CREATE TABLE example (value INTEGER)")
        connection.execute("INSERT INTO example VALUES (?)", (value,))


@pytest.mark.parametrize("scenario_name, download", [
    ("default", False), ("notebook_diagnostics", False), ("notebook_diagnostics", True),
])
def test_prerequisites_preserve_caller_bundle_from_foreign_cwd(tmp_path, monkeypatch, scenario_name, download):
    bundle = load_config_bundle(f"config/scenarios/{scenario_name}.yaml", repo_root=ROOT)
    monkeypatch.chdir(tmp_path)
    calls = []
    ontario_requests = []
    ontario_entry = "fetching.vehicle_population.fetch_and_normalize"

    def consumer(name):
        def prepare(selected, **kwargs):
            assert selected is bundle, name
            if "download" in kwargs:
                assert kwargs["download"] is download, name
            if name == ontario_entry:
                ontario_requests.append(kwargs)
            calls.append(name)
        return prepare

    entries = [
        "fetching.nrcan_ceud.fetch_and_normalize",
        "fetching.nrcan_ceud.fetch_and_normalize_ratings",
        "fetching.statcan_tables.fetch_and_normalize",
        "fetching.cer_enerfuture.fetch_and_normalize",
        "fetching.nlr_atb_autonomie.fetch_and_normalize",
        "fetching.assorted_sources.fetch_and_normalize",
        "fetching.afdc_charger_stations.fetch_and_normalize",
        "fetching.dunsky_charger_inputs.fetch_and_normalize",
        "parameterization.ceud_inputs.prepare_ceud_inputs",
        "fetching.transport_canada_izev.fetch_izev",
        ontario_entry,
        "parameterization.road_aggregation.build_road_aggregation_artifacts",
    ]
    if scenario_name == "notebook_diagnostics":
        entries.extend([
            "fetching.statcan_tables.prepare_ldv_stock_benchmark",
            "fetching.fueleconomy_vehicles.fetch_and_normalize",
            "parameterization.road_aggregation.build_mapping_diagnostic_artifacts",
            "fetching.assorted_sources.fetch_and_normalize_moves5_survival",
            "parameterization.road_lifetimes_survival.build_mto_survival_diagnostic_artifacts",
        ])
    for entry in entries:
        monkeypatch.setattr(entry, consumer(entry))
    request = object()

    def build_request(selected):
        assert selected is bundle
        return request

    def validate_cache(selected):
        assert selected is request
        calls.append("class_cache")

    def fetch_to_cache(selected):
        assert selected is request
        calls.append("class_download")

    monkeypatch.setattr("fetching.fueleconomy_vehicles.build_request", build_request)
    monkeypatch.setattr("fetching.fueleconomy_vehicles.validate_cache", validate_cache)
    monkeypatch.setattr("fetching.fueleconomy_vehicles.fetch_to_cache", fetch_to_cache)
    build_transport.prepare_scenario_inputs(bundle, download=download)

    expected_calls = {*entries, "class_cache"}
    if download:
        expected_calls.add("class_download")
    assert set(calls) == expected_calls

    expected_ontario = [{
        "year": bundle.scenario.existing_capacity.vehicle_population_year,
        "download": download,
        "registered_only": True,
    }]
    if scenario_name == "notebook_diagnostics":
        expected_ontario.insert(0, {"download": download, "registered_only": True})
    assert ontario_requests == expected_ontario


@pytest.mark.parametrize("interruption", [KeyboardInterrupt, SystemExit])
def test_interrupted_bootstrap_closes_database_and_preserves_publication(
    tmp_path, monkeypatch, interruption,
):
    bundle = load_config_bundle(SCENARIO, repo_root=ROOT)
    database = tmp_path / "transport.sqlite"
    small_database(database, 42)
    previous = database.read_bytes()
    connections = []

    def interrupt_preparation(connection, **_kwargs):
        connections.append(connection)
        assert connection.in_transaction
        raise interruption("cancelled build")

    monkeypatch.setattr(build_transport, "prepare_transport_contribution", interrupt_preparation)
    with pytest.raises(interruption, match="cancelled build"):
        build_transport.bootstrap_database(
            bundle=bundle, template_dir=ROOT / "inputs/0_canoe_template",
            database_path=database, overwrite=True,
        )
    assert database.read_bytes() == previous
    assert sorted(path.name for path in tmp_path.iterdir()) == ["transport.sqlite"]
    with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
        connections[0].execute("SELECT 1")


@pytest.mark.parametrize("debug", [False, True])
def test_native_scenario_logs_missing_cache_failure_and_keeps_publication(tmp_path, monkeypatch, debug):
    shutil.copytree(ROOT / "config", tmp_path / "config")
    shutil.copyfile(ROOT / "pyproject.toml", tmp_path / "pyproject.toml")
    monkeypatch.chdir(tmp_path)
    bundle = load_config_bundle("config/scenarios/default.yaml", repo_root=tmp_path)
    database = tmp_path / bundle.paths.outputs.sqlite / bundle.scenario.outputs.sqlite_name
    report = tmp_path / bundle.scenario.outputs.validation_report
    database.parent.mkdir(parents=True)
    report.parent.mkdir(parents=True)
    database.write_bytes(b"previous database")
    report.write_bytes(b"previous report")
    with pytest.raises(FileNotFoundError):
        build_transport.build_from_scenario("config/scenarios/default.yaml", overwrite=True, debug=debug)
    assert database.read_bytes() == b"previous database"
    assert report.read_bytes() == b"previous report"
    logs = list((tmp_path / "outputs/logs").glob("baseline_default_*.log"))
    assert len(logs) == 1
    content = logs[0].read_text(encoding="utf-8")
    assert f"verbosity={'DEBUG' if debug else 'INFO'}" in content
    assert "cache downloads disabled" in content
    assert "Prerequisite fetching.nrcan_ceud.fetch_and_normalize failed" in content
    assert "Total scenario build failed" in content
    assert "Traceback (most recent call last):" in content
    assert "FileNotFoundError" in content
    assert "Scenario build completed:" not in content


@pytest.mark.parametrize("existing_report", [True, False])
def test_publication_preserves_previous_outputs_on_database_replace_failure(tmp_path, monkeypatch, existing_report):
    database, candidate, report = (tmp_path / name for name in ("final.sqlite", "candidate.sqlite", "report.json"))
    small_database(database, 1)
    small_database(candidate, 2)
    before = database.read_bytes()
    if existing_report:
        report.write_bytes(b"previous report")
    original = os.replace

    def fail_database(source, destination):
        if Path(destination) == database:
            raise PermissionError("database held open")
        original(source, destination)

    monkeypatch.setattr(os, "replace", fail_database)
    with pytest.raises(PermissionError, match="held open"):
        build_transport._publish_scenario(candidate, database, {"ok": True}, report)
    assert database.read_bytes() == before
    assert report.read_bytes() == b"previous report" if existing_report else not report.exists()
    assert sorted(path.name for path in tmp_path.iterdir()) == sorted([
        "final.sqlite", "candidate.sqlite", *(["report.json"] if existing_report else []),
    ])


def test_publication_serialization_failure_never_replaces_database_or_report(tmp_path):
    database, candidate, report = (tmp_path / name for name in ("final.sqlite", "candidate.sqlite", "report.json"))
    small_database(database, 1)
    small_database(candidate, 2)
    report.write_bytes(b"previous report")
    before = database.read_bytes()
    with pytest.raises(TypeError):
        build_transport._publish_scenario(candidate, database, {"bad": object()}, report)
    assert database.read_bytes() == before
    assert report.read_bytes() == b"previous report"


@pytest.mark.skipif(os.name != "nt", reason="Windows open-file replacement behavior")
def test_locked_windows_database_preserves_publication(tmp_path):
    database, candidate, report = (tmp_path / name for name in ("final.sqlite", "candidate.sqlite", "report.json"))
    small_database(database, 1)
    small_database(candidate, 2)
    report.write_bytes(b"previous report")
    before = database.read_bytes()
    with closing(sqlite3.connect(database)) as connection:
        connection.execute("BEGIN IMMEDIATE")
        with pytest.raises(PermissionError):
            build_transport._publish_scenario(candidate, database, {"ok": True}, report)
        connection.rollback()
    assert database.read_bytes() == before
    assert report.read_bytes() == b"previous report"


def test_publication_replaces_database_and_report(tmp_path):
    database, candidate, report = (tmp_path / name for name in ("final.sqlite", "candidate.sqlite", "report.json"))
    small_database(database, 1)
    small_database(candidate, 2)
    build_transport._publish_scenario(candidate, database, {"ok": True}, report)
    with closing(sqlite3.connect(database)) as connection:
        assert connection.execute("SELECT value FROM example").fetchall() == [(2,)]
    assert json.loads(report.read_text()) == {"ok": True}
    assert not candidate.exists()


def test_ontario_registered_requests_do_not_require_interim_manifest(tmp_path):
    bundle = load_config_bundle(SCENARIO)
    shutil.copytree(ROOT / "config/parameters", tmp_path / "config/parameters")
    isolated = replace(bundle, repo_root=tmp_path)
    requests = registered_requests(isolated, year=2025)
    assert len(requests) == 1 and requests[0].expected_sha256
    assert not requests[0].cache_path.exists()
    with pytest.raises(FileNotFoundError):
        validate_source(requests[0])
    requests[0].cache_path.parent.mkdir(parents=True)
    requests[0].cache_path.write_bytes(b"changed archive")
    with pytest.raises(ValueError, match="SHA-256 changed"):
        validate_source(requests[0])


@pytest.mark.parametrize("change, match", [("hash", "pattern"), ("duplicate", "duplicate years"), ("year", "No registered Ontario archive")])
def test_ontario_rejects_invalid_registration_before_io(tmp_path, change, match):
    bundle = load_config_bundle(SCENARIO)
    shutil.copytree(ROOT / "config/parameters", tmp_path / "config/parameters")
    sources = bundle.sources.model_copy(deep=True)
    resources = sources.sources["ontario_ministry_transport_vehicle_population"].adapter["registered_resources"]
    if change == "hash":
        resources[0]["cache_sha256"] = "invalid"
    elif change == "duplicate":
        resources.append(resources[0])
    with pytest.raises(ValueError, match=match):
        registered_requests(replace(bundle, sources=sources, repo_root=tmp_path), year=1901 if change == "year" else 2025)


def isolated_repository(destination):
    """Only versioned controls and registered raw inputs; no generated handoffs."""
    for folder in ("config", "inputs/0_cache", "inputs/0_external_models", "inputs/0_manual_params", "inputs/0_canoe_template"):
        shutil.copytree(ROOT / folder, destination / folder, ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copyfile(ROOT / "pyproject.toml", destination / "pyproject.toml")


SUPPORTED_SCENARIOS = tuple(sorted(path.name for path in (ROOT / "config/scenarios").glob("*.yaml")))
STABLE_ALTERNATIVES = {
    "mhdv_weight_calibration": {"efficiencies": {"mhdv_weight_calibration": True}},
    "explicit_chargers": {
        "ev_chargers": {"charger_type_classes": "explicit"},
        "charging_profiles": {"travel_behavior_source": "none"},
    },
    "advanced_methods": {
        "efficiencies": {"atb_trajectory": "Advanced"},
        "costs": {"atb_trajectory": "Advanced"},
        "demand": {"future_car_demand": "extrapolated"},
        "sources": {"nrcan_ceud_beyond_observed": "extrapolated"},
        "BEV_PHEV_range_representation": {"mode": "none"},
        "charging_profiles": {"charging_strategy": "night"},
        "embodied_materials": "lightweight",
    },
    "conservative_day": {
        "efficiencies": {"atb_trajectory": "Conservative"},
        "costs": {"atb_trajectory": "Conservative"},
        "charging_profiles": {"charging_strategy": "day"},
    },
    "tts_uncontrolled": {
        "charging_profiles": {"travel_behavior_source": "tts"},
    },
    "tts_night": {"charging_profiles": {"travel_behavior_source": "tts", "charging_strategy": "night"}},
    "tts_day": {"charging_profiles": {"travel_behavior_source": "tts", "charging_strategy": "day"}},
    "nhtsa_fixed": {
        "lifetimes": {"survival_curves": False, "road_lifetime_survival_source": "nhtsa_nems"},
        "charging_profiles": {"travel_behavior_source": "none"},
    },
}


@pytest.mark.parametrize("processed_only", [False, True])
def test_native_rejects_experimental_vkt_before_preparation(tmp_path, monkeypatch, processed_only):
    shutil.copytree(ROOT / "config", tmp_path / "config")
    shutil.copyfile(ROOT / "pyproject.toml", tmp_path / "pyproject.toml")
    path = tmp_path / "config/scenarios/default.yaml"
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    payload["road_utilization"]["vkt_schedules"] = True
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(build_transport, "prepare_scenario_inputs",
                        lambda *_args, **_kwargs: pytest.fail("Experimental VKT reached acquisition"))
    with pytest.raises(ValueError, match="vkt_schedules requires dual-index LACF insertion"):
        build_transport.build_from_scenario(path, processed_only=processed_only)
    assert not (tmp_path / "outputs").exists()


def test_caller_preparation_rejects_experimental_vkt_before_template_io(tmp_path):
    bundle = load_config_bundle("config/scenarios/default.yaml", repo_root=ROOT)
    bundle = replace(bundle, scenario=bundle.scenario.model_copy(update={
        "road_utilization": bundle.scenario.road_utilization.model_copy(update={"vkt_schedules": True}),
    }))
    with closing(sqlite3.connect(":memory:")) as connection:
        with pytest.raises(ValueError, match="vkt_schedules requires dual-index LACF insertion"):
            build_transport.prepare_transport_contribution(connection, bundle=bundle, template_dir=tmp_path / "absent")
        assert not connection.in_transaction
        assert connection.execute("SELECT name FROM sqlite_master").fetchall() == []


@pytest.mark.skipif(
    os.environ.get("CANOE_SCENARIO_MATRIX") != "1",
    reason="Set CANOE_SCENARIO_MATRIX=1 with registered raw/model inputs for serial clean builds",
)
@pytest.mark.parametrize("case", [*SUPPORTED_SCENARIOS, *STABLE_ALTERNATIVES])
def test_supported_scenarios_and_stable_methods_rebuild_without_derived_inputs(tmp_path, monkeypatch, case):
    """Native builds cover presets and alternate methods, never precomputed ETL outputs.

    Alternative cases cover method selections, not their Cartesian product. Each case
    owns every mutable route, including caches and external-model inputs. Run serially.
    """
    isolated_repository(tmp_path)
    monkeypatch.chdir(tmp_path)
    scenario = f"config/scenarios/{case}" if case in SUPPORTED_SCENARIOS else "config/scenarios/default.yaml"
    if case in STABLE_ALTERNATIVES:
        path = tmp_path / scenario
        payload = yaml.safe_load(path.read_text(encoding="utf-8"))
        payload["geography"]["regions"] = ["ON"]
        payload["comparison"]["mode"] = "none"
        for section, value in STABLE_ALTERNATIVES[case].items():
            if isinstance(value, dict):
                payload[section].update(value)
            else:
                payload[section] = value
        path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    for relative in ("inputs/1_interim", "inputs/2_processed", "inputs/validation", "outputs"):
        assert not (tmp_path / relative).exists(), relative

    def no_network(*_args, **_kwargs):
        pytest.fail("network access during independent registered-input rebuild")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(socket, "create_connection", no_network)
    report, report_path = build_transport.build_from_scenario(scenario, export_processed=True)
    assert report_path.is_file()
    assert report["validation"]["ok"] and report["validation"]["foreign_key_violations"] == 0
    assert report["parameter_support"]["ok"], report["parameter_support"]
    assert report["orchestration"] == {"prerequisites": "replayed", "download_sources": False}
    assert report["processed_tables"]["ok"]
    if case == "mhdv_weight_calibration":
        fits = report["efficiencies"]["mhdv_weight_calibration"]
        assert {(fit["region"], fit["mode"]) for fit in fits} == {
            ("ON", "medium_trucks"), ("ON", "heavy_trucks"),
        }
        assert report["costs"]["mhdv_weight_calibration"] == fits
        assert any(fit["transferred_share"] > 0 for fit in fits)
        # Reuse the same physical inputs to isolate the effect of fitting the weights.
        payload["efficiencies"]["mhdv_weight_calibration"] = False
        control_path = tmp_path / "config/scenarios/control.yaml"
        control_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
        control = load_config_bundle(control_path)
        control_database = tmp_path / "control.sqlite"
        build_transport.bootstrap_database(
            bundle=control, template_dir=resolve_input_path(control, "template"), database_path=control_database,
        )
        delta = compare_scenario_databases(
            Path(report["database"]), control_database, absolute_tolerance=1e-12, relative_tolerance=1e-10,
            include_provenance=False,
        )
        assert set(delta["changed_tables"]) == {"cost_invest", "cost_variable"}
        for table in delta["changed_tables"]:
            changes = delta["tables"][table]
            assert changes["candidate_only_keys"] == changes["reference_only_keys"] == 0
            assert changes["value_differences"] > 0
    with closing(sqlite3.connect(report["database"])) as connection:
        assert connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
        assert connection.execute("SELECT COUNT(*) FROM efficiency").fetchone()[0] > 0
        assert connection.execute("SELECT COUNT(*) FROM data_source").fetchone()[0] > 0
        configured = load_config_bundle(scenario)
        mode = configured.scenario.ev_chargers.charger_type_classes
        expected = ({"T_LDV_CHRG_PUB_L2", "T_LDV_CHRG_PUB_FC", "T_LDV_CHRG_PRIV",
                     "T_MHDV_CHRG_NIGHT", "T_MHDV_CHRG_FC"} if mode == "explicit" else
                    {"T_LDV_CHRG_EX", "T_LDV_CHRG_N", "T_MHDV_CHRG_EX", "T_MHDV_CHRG_N"})
        assert {row[0] for row in connection.execute("SELECT tech FROM technology WHERE category='charger'")} == expected
        if mode == "explicit":
            assert connection.execute("SELECT COUNT(*) FROM tech_group WHERE group_name LIKE 'T_%CHRG%'").fetchone()[0] == 8
            assert connection.execute("SELECT COUNT(*) FROM limit_capacity_share").fetchone()[0] == 6 * len(
                report["periods"]["model"])
            assert connection.execute("SELECT COUNT(*) FROM capacity_factor_tech").fetchone()[0] == 0
            private = connection.execute(
                "SELECT DISTINCT data_source,dq_cred,dq_geog,dq_struc,dq_tech,dq_time "
                "FROM limit_annual_capacity_factor WHERE tech_or_group='T_LDV_CHRG_PRIV'"
            ).fetchall()
            quality = configured.sources.resolved_data_quality(
                "jonas_ev_charging_utilization", "residential_l2_utilization",
            ).row_fields()
            assert private == [("T41", *(quality[key] for key in (
                "dq_cred", "dq_geog", "dq_struc", "dq_tech", "dq_time",
            )))]


@pytest.mark.skipif(os.environ.get("CANOE_OFFLINE_INTEGRATION") != "1", reason="Set CANOE_OFFLINE_INTEGRATION=1 with registered caches/external inputs available")
def test_real_offline_scenario_clean_replay_freshness_and_failure(tmp_path, monkeypatch):
    """Exercise complete ten-region compilation with real inputs and network denied."""
    isolated_repository(tmp_path)
    monkeypatch.chdir(tmp_path)

    def no_network(*args, **kwargs):
        pytest.fail("network access during offline scenario build")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(socket, "create_connection", no_network)
    monkeypatch.setattr(sys, "argv", ["build_transport.py", "--scenario", SCENARIO])
    build_transport.main()
    bundle = load_config_bundle(SCENARIO)
    report_path = tmp_path / bundle.scenario.outputs.validation_report
    first = json.loads(report_path.read_text())
    database = Path(first["database"])
    reference = tmp_path / "reference.sqlite"
    shutil.copyfile(database, reference)
    original = (file_sha256(database), file_sha256(report_path))
    with pytest.raises(FileExistsError):
        build_transport.build_from_scenario(SCENARIO)
    assert original == (file_sha256(database), file_sha256(report_path))

    # Explicit research preparation must survive every later production replay.
    from fetching.vehicle_population import fetch_and_normalize, load_history_manifest
    from fetching.fueleconomy_vehicles import fetch_and_normalize as normalize_fueleconomy
    from parameterization.road_aggregation import build_mapping_diagnostic_artifacts
    from parameterization.road_lifetimes_survival import build_mto_survival_diagnostic_artifacts
    fetch_and_normalize(SCENARIO, download=False)
    assert len(load_history_manifest(bundle)) == 11
    normalize_fueleconomy(SCENARIO, download=False)
    build_mapping_diagnostic_artifacts(SCENARIO)
    build_mto_survival_diagnostic_artifacts(SCENARIO)
    # Capture the complete opt-in evidence, then exercise the actual recorded loader.
    from fetching.assorted_sources import fetch_and_normalize_moves5_survival
    from validation.notebook_evidence import publish_notebook_evidence, stage_notebook_evidence
    from validation.vehicle_stock_diagnostic import load_stock_diagnostic
    fetch_and_normalize_moves5_survival(SCENARIO, download=False)
    diagnostic_scenario = bundle.scenario.model_copy(deep=True)
    diagnostic_scenario.notebook_diagnostics = ["vehicle_stock"]
    diagnostic_bundle = replace(bundle, scenario=diagnostic_scenario)
    publish_notebook_evidence(stage_notebook_evidence(diagnostic_bundle, first))
    evidence = load_stock_diagnostic(repo_root=tmp_path)
    years = set(evidence["source_manifest"].year)
    assert len(years) == 11 and set(evidence["status_long"].report_year) == years
    assert set(evidence["passenger_cohorts"].report_year) == years
    assert not evidence["legacy_survival"].empty
    diagnostic_families = ("ontario_vehicle_population", "vehicle_survival_interim", "lifetime_validation", "vehicle_mapping_review")
    history_hashes = {
        path: file_sha256(path)
        for family in diagnostic_families
        for path in resolve_artifact_path(bundle, family).rglob("*")
        if path.is_file()
    }

    # Both corrupt existing and absent derived prerequisites must be regenerated.
    bundle = load_config_bundle(SCENARIO)
    ceud_rules = load_harmonization_rules(bundle, "nrcan_ceud")
    ceud = resolve_input_path(bundle, "interim", ceud_rules["interim_subdir"],
                              ceud_rules["region_output_template"].format(region="on"))
    ceud.write_text("stale derived evidence\n")
    aggregation = resolve_artifact_path(bundle, "road_aggregation")
    missing = next(aggregation.glob("*.csv"))
    missing.unlink()
    second, _ = build_transport.build_from_scenario(SCENARIO, overwrite=True)
    assert second["validation"]["foreign_key_violations"] == 0
    comparison = compare_scenario_databases(database, reference, absolute_tolerance=0, relative_tolerance=0, include_provenance=True)
    assert comparison["equivalent"], comparison
    assert missing.is_file() and "stale derived evidence" not in ceud.read_text()
    assert history_hashes == {path: file_sha256(path) for path in history_hashes}
    assert len(load_history_manifest(bundle)) == 11

    # A genuine absent registered cache cannot be masked by the freshly built CSVs.
    from fetching.nrcan_ceud import iter_table_requests
    request = next(request for request in iter_table_requests(load_config_bundle(SCENARIO)) if request.table_meta.required)
    request.cache_path.unlink()
    previous = (file_sha256(database), file_sha256(report_path))
    with pytest.raises(FileNotFoundError):
        build_transport.build_from_scenario(SCENARIO, overwrite=True)
    assert previous == (file_sha256(database), file_sha256(report_path))


@pytest.mark.skipif(os.environ.get("CANOE_OFFLINE_INTEGRATION") != "1", reason="Set CANOE_OFFLINE_INTEGRATION=1 with registered caches/external inputs available")
def test_moves_offline_scenario_replays_both_lifetime_modes_and_rejects_missing_cache(tmp_path, monkeypatch):
    """Run the native lifecycle serially from raw inputs, with no network or shared writes."""
    isolated_repository(tmp_path)
    monkeypatch.chdir(tmp_path)

    def no_network(*args, **kwargs):
        pytest.fail("network access during offline MOVES5 scenario build")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(socket, "create_connection", no_network)
    scenario_path = tmp_path / SCENARIO
    payload = yaml.safe_load(scenario_path.read_text(encoding="utf-8"))
    payload["geography"]["regions"] = ["ON"]
    payload["lifetimes"]["road_lifetime_survival_source"] = "moves"
    payload["comparison"]["mode"] = "none"
    road_technology_totals = None
    for curves in (True, False):
        payload["lifetimes"]["survival_curves"] = curves
        scenario_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
        report, _ = build_transport.build_from_scenario(SCENARIO, overwrite=True)
        assert report["validation"]["foreign_key_violations"] == 0
        assert report["orchestration"] == {"prerequisites": "replayed", "download_sources": False}
        bundle = load_config_bundle(SCENARIO)
        database = Path(report["database"])
        with closing(sqlite3.connect(database)) as connection:
            assert connection.execute("PRAGMA foreign_key_check").fetchall() == []
            assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            for prefix, absent in (("T_LDV_C_", "T09"), ("T_LDV_LTP_", "T09"),
                                   ("T_LDV_LTF_", "T09"), ("T_HDV_T_", "T10"),
                                   ("T_MDV_T_", "T09")):
                data_ids = connection.execute(
                    "SELECT DISTINCT data_id FROM existing_capacity WHERE substr(tech, 1, ?) = ?",
                    (len(prefix), prefix),
                ).fetchall()
                assert data_ids
                for (data_id,) in data_ids:
                    contributors = {row[0] for row in connection.execute(
                        "SELECT source_id FROM data_source WHERE data_id = ?", (data_id,),
                    )}
                    assert "T39" in contributors and absent not in contributors
            if curves:
                result = connection.execute(
                    "SELECT fraction, data_source, dq_cred, dq_geog, dq_struc, dq_tech, dq_time "
                    "FROM lifetime_survival_curve WHERE tech = 'T_HDV_T_DSL_N' AND vintage = 2025 AND period = 2045"
                ).fetchone()
                quality = bundle.sources.sources["epa_moves_heavy_truck_survival"].data_quality
                assert result[1:] == ("T39", *(getattr(quality, name) for name in (
                    "dq_cred", "dq_geog", "dq_struc", "dq_tech", "dq_time",
                )))
                rules = load_harmonization_rules(bundle, "assorted_sources")
                annual = pd.read_csv(resolve_input_path(bundle, "interim", rules["interim_subdir"], rules["epa_moves5"]["output_file"]))
                annual = annual.loc[annual.source_vehicle_class_label.eq(
                    rules["epa_moves5"]["class_columns"]["heavy_trucks"],
                )]
                survival = annual.sort_values("vehicle_age").annual_survival_rate.cumprod().shift(1, fill_value=1.0)
                assert result[0] == pytest.approx(survival.iloc[20:25].mean())
            else:
                assert connection.execute(
                    "SELECT lifetime, data_source FROM lifetime_tech WHERE tech = 'T_HDV_T_DSL_EX'"
                ).fetchall() == [(20, "T39")]
                assert connection.execute(
                    "SELECT lifetime, data_source FROM lifetime_tech WHERE tech = 'T_MDV_T_DSL_EX'"
                ).fetchall() == [(20, "T39")]
                assert connection.execute("SELECT COUNT(*) FROM lifetime_survival_curve").fetchone()[0] == 0

        stock_rules = load_harmonization_rules(bundle, "road_stocks_and_demands")["existing_capacity"]
        cohorts = pd.read_csv(resolve_artifact_path(bundle, "existing_capacity_interim") / stock_rules["age_cohorts_file"])
        heavy = cohorts.loc[cohorts.road_class.eq("heavy_trucks")]
        if curves:
            expected = (bundle.scenario.periods.base_year - heavy.age).ge(min(bundle.scenario.periods.existing)) & (
                bundle.scenario.periods.model[0] - bundle.scenario.periods.base_year + heavy.age
            ).le(bundle.scenario.lifetimes.survival_curve_max_age)
            expected &= (
                bundle.scenario.periods.model[0] - heavy.vintage + bundle.scenario.periods.step - 1
            ).le(bundle.scenario.lifetimes.survival_curve_max_age)
        else:
            expected = (heavy.vintage_year + 20).gt(bundle.scenario.periods.model[0]) & (
                heavy.vintage + 20
            ).gt(bundle.scenario.periods.model[0])
        assert heavy.eligible_first_model_period.tolist() == expected.tolist()
        fuel_shares = pd.read_csv(
            resolve_artifact_path(bundle, "existing_capacity_interim") / stock_rules["fuel_shares_file"]
        )
        totals = fuel_shares.groupby(["region", "road_class", "tech"]).capacity.sum().to_dict()
        if road_technology_totals is not None:
            assert totals == pytest.approx(road_technology_totals, abs=1e-9)
        road_technology_totals = totals

    # A selected missing raw PDF cannot be hidden by the already normalized CSV.
    report_path = tmp_path / bundle.scenario.outputs.validation_report
    previous = file_sha256(database), file_sha256(report_path)
    cache = resolve_input_path(bundle, "cache", bundle.sources.sources["epa_moves_heavy_truck_survival"].adapter["cache_path"])
    assert cache.is_relative_to(tmp_path)
    cache.unlink()
    with pytest.raises(FileNotFoundError, match="MOVES|moves6|420r26010"):
        build_transport.build_from_scenario(SCENARIO, overwrite=True)
    assert previous == (file_sha256(database), file_sha256(report_path))
