"""
usrdef.py

Description: User-defined diagnostic functions for NEMO Pipeline.

Created By: Ollie Tooth (oliver.tooth@noc.ac.uk)
Date Created: 24/09/2026
"""

# -- Import dependencies -- #
import xarray as xr
from nemo_cookbook import NEMODataTree

from nemo_pipeline.diagnostics.base import InputVariable, NEMODiagnostic


# -- User-Defined Diagnostics -- #
class example_diagnostic(NEMODiagnostic):
    """
    Example user-defined diagnostic template.

    Diagnostic variables include:
    - variable: description of the variable
    """
    # ====== Diagnostic Properties ====== #
    # Name of the diagnostic -> added as global attribute `nemo_diagnostic_name` in output dataset.
    name = "example_diagnostic"
    # Description of the diagnostic -> added as global attribute `nemo_diagnostic_description` in output dataset.
    description = "Example user-defined diagnostic template."
    # Version of the diagnostic -> added as global attribute `nemo_diagnostic_version` in output dataset.
    version = "0.1.0"

    # Input variables required to compute the diagnostic in format:
    # InputVariable("grid_name", "variable_name", ("dim1", "dim2", ...), aliases=("alias1", "alias2", ...)),
    input_vars = (
        InputVariable("gridT", "tos_con", ("time_counter", "k", "j", "i"), aliases=("tos",)),
    )
    output_cf_attrs = {
        "output_variable": {"standard_name": "Example_Output", "long_name": "example output variable", "units": "example units"},
        }
    # ====== Diagnostic Definition ====== #
    def _compute(self, nemo: NEMODataTree, offset: float) -> xr.Dataset:
        # --- Calculate area-weighted average sea surface temperature --- #
        nda = nemo[f"gridT/{self._inputs['tos_con']}"].weighted_mean(dims=["i", "j"], skipna=True)
        ds = xr.Dataset({"tos_con": nda.data})

        return ds
