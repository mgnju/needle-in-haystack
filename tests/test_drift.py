import numpy as np

from drift import level, psi

REFERENCE = np.random.default_rng(0).normal(0, 1, 10_000)


def test_identical_data_has_no_drift():
    assert psi(REFERENCE, REFERENCE) == 0


def test_shifted_data_is_major_drift():
    assert level(psi(REFERENCE, REFERENCE + 1)) == "major"


def test_a_fresh_sample_of_the_same_spread_is_stable():
    fresh = np.random.default_rng(1).normal(0, 1, 10_000)
    assert level(psi(REFERENCE, fresh)) == "stable"
