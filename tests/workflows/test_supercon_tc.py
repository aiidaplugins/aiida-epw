"""Regression tests for extracting Tc from temperature scans."""

from unittest.mock import MagicMock

import numpy
import pytest
from aiida import orm

from aiida_epw.tools.calculators import _calculate_iso_tc
from aiida_epw.tools.parsers import parse_epw_max_eigenvalue
from aiida_epw.workflows.supercon import SuperConWorkChain, calculate_tc


def test_local_interpolation():
    """Unrelated negative values at higher T do not invalidate a good bracket."""
    scan = numpy.array([[5, 1.3], [10, 0.9], [15, -1.2], [20, -0.6]])
    assert _calculate_iso_tc(scan) == pytest.approx(8.75)
    assert _calculate_iso_tc(scan[::-1]) == pytest.approx(8.75)
    scan[1, 1] = 1.0
    assert _calculate_iso_tc(scan) == 10.0


@pytest.mark.parametrize(
    "scan",
    [
        [[1, 0.8], [2, 0.5]],  # crossing below the scan or absent
        [[1, 1.5], [2, 1.2]],  # above the scan
        [[1, 1.5], [2, -1.3], [5, -0.5]],  # change of sign
        [[1, 1.3], [2, 0.8], [3, 1.1]],  # multiple crossings
        [[1, 0.8], [2, 1.3]],  # upward crossing
        [[1, 1.1], [1, 0.9]],  # duplicate temperature
        [[1, 1.1], [2, numpy.nan]],
        [[1, 1.0], [2, 1.0]],
        [],
    ],
)
def test_unresolved_scan(scan):
    assert numpy.isnan(_calculate_iso_tc(scan, require_bracket=True))


def test_analysis_conventions():
    """Retain the opt-in extrapolation and analysis helper's below-grid zero."""
    below = numpy.array([[1, 0.8], [2, 0.5]])
    assert _calculate_iso_tc(below) == 0.0
    assert numpy.isnan(_calculate_iso_tc(below, require_bracket=True))
    above = numpy.array([[1, 1.5], [2, 1.25]])
    assert _calculate_iso_tc(above, allow_extrapolation=True) == pytest.approx(3.0)


def test_unresolved_workflow_preserves_trace(files_path):
    """The EPW output switches from a positive to a negative mode at 13–14 K."""
    path = files_path / "tools/parsers/linearized_iso_eliashberg/aiida.out"
    trace = parse_epw_max_eigenvalue(path.read_text())["max_eigenvalue"]
    assert trace[12, 1] > 1 and trace[13, 1] < 0
    wc = MagicMock()
    outputs = wc.ctx.final_epw_iso.outputs
    outputs.max_eigenvalue = orm.XyData()
    outputs.max_eigenvalue.set_array("max_eigenvalue", trace)
    status = SuperConWorkChain.results(wc)
    assert status == wc.exit_codes.ERROR_UNRESOLVED_TC
    assert dict(call.args for call in wc.out.call_args_list) == {
        "parameters": outputs.output_parameters,
        "max_eigenvalue": outputs.max_eigenvalue,
        "a2f": outputs.a2f,
    }


def test_resolved_workflow():
    """A later sign switch leaves an earlier crossing intact."""
    wc = MagicMock()
    xy = orm.XyData()
    xy.set_array("max_eigenvalue", numpy.array([[5.0, 1.3], [10.0, 0.9], [15.0, -1.2]]))
    wc.ctx.final_epw_iso.outputs.max_eigenvalue = xy
    assert SuperConWorkChain.results(wc) is None
    outputs = dict(call.args for call in wc.out.call_args_list)
    assert outputs["Tc_iso"].value == pytest.approx(8.75)


@pytest.mark.parametrize(
    "values, expected", [([0.8, 0.6], None), ([1.4, 1.1], None), ([1.2, 0.8], 15.0)]
)
def test_calculation_status(values, expected):
    xy = orm.XyData()
    xy.set_array("max_eigenvalue", numpy.column_stack(([10.0, 20.0], values)))
    result, node = calculate_tc.run_get_node(xy)
    if expected is None:
        assert node.exit_status == 405
        assert node.base.links.get_outgoing().all() == []
    else:
        assert node.is_finished_ok
        assert result.value == pytest.approx(expected)
