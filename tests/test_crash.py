import pytest

from bench.crash import run


@pytest.mark.parametrize("mode", ["always", "group", "never"])
def test_no_acknowledged_write_lost_across_sigkills(mode):
    result = run(mode, rounds=3, clients=4, seed=1, min_s=0.2, max_s=0.6, log=lambda *_: None)
    assert result["acked"] > 0 and result["checked"] >= result["acked"]
