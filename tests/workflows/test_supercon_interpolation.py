"""Engine tests for SuperConWorkChain without a convergence threshold."""

import numpy as np
import pytest
from aiida import orm
from aiida.engine import ExitCode, append_, calcfunction, run_get_node

from aiida_epw.workflows.supercon import SuperConWorkChain


@calcfunction
def interpolate(distance):
    """Use an in-memory calculation instead of an EPW executable."""
    if distance.value > 0.3:
        return ExitCode(420, "Simulated failed interpolation")
    spectrum = orm.ArrayData()
    spectrum.set_array("frequency", np.array([1.0, 2.0]))
    return {
        "a2f": spectrum,
        "output_parameters": orm.Dict({"Allen_Dynes_Tc": 1.0, "allen_dynes": 1.0}),
    }


class InterpolationProbe(SuperConWorkChain):
    """Run the production outline, stopping at the first final calculation."""

    @classmethod
    def define(cls, spec):
        super().define(spec)
        # The offline steps do not require remote folders or EPW inputs.
        for name in (
            "structure",
            "parent_folder_epw",
            "epw_interp",
            "epw_final_iso",
            "epw_final_aniso",
        ):
            spec.inputs.pop(name)
        spec.exit_code(499, "REACHED_FINAL", message="Reached the final EPW stage.")

    def run_conv(self):
        _, child = interpolate.run_get_node(self.ctx.interpolation_list.pop())
        return {"epw_interp": append_(child)}

    def run_final_epw_iso(self):
        # Stop before submitting any jobs. Record the chosen interpolation.
        self.out("parameters", self.ctx.epw_interp[-1].outputs.output_parameters)
        return self.exit_codes.REACHED_FINAL


@pytest.mark.parametrize(
    "distances,force,attempts,success",
    [
        (0.2, False, 1, True),
        ([0.1, 0.4, 0.2], True, 2, True),
        ([0.5, 0.4], True, 2, False),
        ([], False, 0, False),
    ],
)
def test_optional_threshold(distances, force, attempts, success):
    """Require a successful interpolation even if no convergence test is requested."""
    outputs, node = run_get_node(
        InterpolationProbe,
        interpolation_distance=(
            orm.List(distances) if isinstance(distances, list) else orm.Float(distances)
        ),
        always_run_final=orm.Bool(force),
    )
    children = [child for child in node.called if child.process_label == "interpolate"]
    assert len(children) == attempts
    codes = InterpolationProbe.exit_codes
    if success:
        assert node.exit_status == codes.REACHED_FINAL.status
        assert outputs["parameters"].creator.inputs.distance.value == 0.2
    else:
        assert node.exit_status == codes.ERROR_SUB_PROCESS_EPW_INTERP.status
        assert "parameters" not in outputs


def test_with_threshold_uses_convergence_loop():
    """The explicit threshold still needs three successful interpolations."""
    outputs, node = run_get_node(
        InterpolationProbe,
        interpolation_distance=orm.List([0.3, 0.2, 0.1, 0.05]),
        convergence_threshold=orm.Float(0.01),
    )
    assert node.exit_status == InterpolationProbe.exit_codes.REACHED_FINAL.status
    assert outputs["parameters"].creator.inputs.distance.value == 0.1
