"""Calculators for the superconductivity analysis."""

import numpy
from aiida import orm
from aiida.engine import ExitCode, calcfunction
from numpy.typing import ArrayLike
from scipy.interpolate import interp1d

meV_to_Kelvin = 11.604518121550082


def allen_dynes(lambo, omega_log, mu_star):
    """Calculate the Allen-Dynes critical temperature Tc."""
    if lambo - mu_star * (1 + 0.62 * lambo) < 0:
        return 0
    else:
        return (
            omega_log
            * numpy.exp(-1.04 * (1 + lambo) / (lambo - mu_star * (1 + 0.62 * lambo)))
            / 1.2
        )


def calculate_lambda_omega(frequency: ArrayLike, spectrum: ArrayLike) -> tuple:
    """Calculate lambda and omega_log from the parsed a2F spectrum.

    :param frequency: Frequency array on which the a2F spectrum is defined [meV].
    :param spectrum: a2F spectral function values.

    :returns: Tuple of the calculated lambda and omega_log values.
    """
    lambda_ = 2 * numpy.trapezoid(spectrum / frequency, frequency)  # unitless
    omega_log = numpy.exp(
        2
        / lambda_
        * numpy.trapezoid(spectrum / frequency * numpy.log(frequency), frequency)
    )  # eV
    omega_log = omega_log * meV_to_Kelvin

    return lambda_, omega_log


def _calculate_iso_tc(
    max_eigenvalue, allow_extrapolation=False, *, require_bracket=False
):
    """Find a unique downward crossing of +1 in temperature order.

    Keep the analysis helper's zero convention for a scan entirely below
    unity. The workflow requires an observed crossing instead. Unresolved
    estimates are NaN here and must not be stored as AiiDA floats.
    """
    data = numpy.asarray(max_eigenvalue, dtype=float)
    if (
        data.ndim != 2
        or data.shape[1] != 2
        or not len(data)
        or not numpy.isfinite(data).all()
    ):
        return numpy.nan
    temperatures, values = data[numpy.argsort(data[:, 0])].T
    if numpy.any(numpy.diff(temperatures) <= 0):
        return numpy.nan
    if values.max() < 1.0 and not require_bracket:
        return 0.0
    if values.min() > 1.0:
        if allow_extrapolation and not require_bracket:
            print(
                "This Tc is estimated from the extrapolation of the max eigenvalues. Please check whether it's reliable."
            )
            f_extrapolate = interp1d(
                values,
                temperatures,
                kind="linear",  # Can be 'linear', 'quadratic', etc. for interpolation
                bounds_error=False,  # Do not raise an error for out-of-bounds values
                fill_value="extrapolate",  # Extrapolate using a line from the last two points
            )
            return float(f_extrapolate(1.0))
        return numpy.nan

    # A power iteration can switch to a large negative eigenvalue. Sorting
    # by eigenvalue would bridge unrelated temperatures across that switch.
    j = int(numpy.flatnonzero(values <= 1.0)[0])
    if numpy.any(values[j + 1 :] >= 1.0):
        return numpy.nan
    if values[j] == 1.0:
        return float(temperatures[j])
    if j == 0 or values[j] <= 0:
        return numpy.nan
    fraction = (values[j - 1] - 1.0) / (values[j - 1] - values[j])
    return float(
        temperatures[j - 1] + fraction * (temperatures[j] - temperatures[j - 1])
    )


@calcfunction
def calculate_iso_tc(max_eigenvalue: orm.XyData) -> orm.Float | ExitCode:
    """Calculate the isotropic critical temperature Tc from the linearized Eliashberg equations."""
    tc = _calculate_iso_tc(max_eigenvalue.get_array("max_eigenvalue"))
    if not numpy.isfinite(tc):
        return ExitCode(405, "Cannot resolve a unique isotropic Tc.")
    return orm.Float(tc)


# This function is taken from https://www.sciencedirect.com/science/article/pii/S0010465516302260 eq.81
def bcs_gap_function(T, Tc, p, Delta_0):
    """BCS gap function."""
    return Delta_0 * numpy.sqrt(1 - (T / Tc) ** p)
