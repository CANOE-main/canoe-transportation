import pytest

from parameterization.mhdv_weight_calibration import fit_weight_transfer
from validation.config_models import ScenarioEfficiencies


@pytest.mark.parametrize(
    ("target", "transfer", "expected", "status", "weights"),
    [
        (7.8, 0.0, 7.8, "matched", (0.2, 0.6, 0.2)),
        (8.3, 0.1, 8.3, "matched", (0.1, 0.6, 0.3)),
        (9.4, 0.5, 9.4, "matched", (0.0, 0.3, 0.7)),
        (7.3, 0.1, 7.3, "matched", (0.3, 0.6, 0.1)),
        (4.0, 0.8, 5.0, "unreachable", (1.0, 0.0, 0.0)),
        (12.0, 0.8, 10.0, "unreachable", (0.0, 0.0, 1.0)),
    ],
)
def test_minimum_share_transfer(target, transfer, expected, status, weights):
    prior = {"low": 0.2, "mid": 0.6, "high": 0.2}
    fit = fit_weight_transfer(
        prior, {"low": 5, "mid": 8, "high": 10}, target, tolerance=1e-9,
    )
    assert fit["status"] == status
    assert fit["transferred_share"] == pytest.approx(transfer)
    assert fit["calibrated_mj_per_vkm"] == pytest.approx(expected)
    assert fit["residual_mj_per_vkm"] == pytest.approx(expected - target)
    assert fit["calibrated_weights"] == pytest.approx(dict(zip(prior, weights, strict=True)))


def test_zero_weight_donor_can_gain_weight_in_reverse():
    fit = fit_weight_transfer(
        {"class2": 0.0, "class3": 0.5, "class4": 0.5},
        {"class2": 6.0, "class3": 9.0, "class4": 11.0}, 9.0, tolerance=1e-9,
    )
    assert fit["transferred_share"] == pytest.approx(0.2)
    assert fit["calibrated_weights"] == pytest.approx({"class2": 0.2, "class3": 0.5, "class4": 0.3})


def test_zero_consumption_leverage_preserves_prior():
    prior = {"daycab": 0.3, "sleeper": 0.7}
    fit = fit_weight_transfer(
        prior,
        {"daycab": 10.0, "sleeper": 10.0}, 9.0, tolerance=1e-9,
    )
    assert fit["status"] == "unreachable"
    assert fit["calibrated_weights"] == prior


def test_calibration_field_defaults_off_and_requires_boolean():
    options = {"atb_trajectory": "Mid", "ceud_energy_calibration": False}
    assert not ScenarioEfficiencies.model_validate(options).mhdv_weight_calibration
    assert ScenarioEfficiencies.model_validate({**options, "mhdv_weight_calibration": True}).mhdv_weight_calibration
    with pytest.raises(ValueError, match="mhdv_weight_calibration"):
        ScenarioEfficiencies.model_validate({**options, "mhdv_weight_calibration": "true"})
