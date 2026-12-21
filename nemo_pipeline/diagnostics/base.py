"""
base.py

Description: Defined NEMODiagnostic Abstract Base Class for NEMO Pipeline.

Created By: Ollie Tooth (oliver.tooth@noc.ac.uk)
Date Created: 24/09/2026
"""

# -- Import dependencies -- #
from __future__ import annotations

import json
import warnings
from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from typing import ClassVar

import xarray as xr
from nemo_cookbook import NEMODataTree


@dataclass(frozen=True)
class InputVariable:
    grid: str
    name: str
    dims: tuple[str, ...] | None = None
    aliases: tuple[str, ...] = ()


class NEMODiagnostic(ABC):
    name: ClassVar[str | None] = None
    description: ClassVar[str | None] = None
    version: ClassVar[str | None] = None

    input_vars: ClassVar[tuple[InputVariable, ...]] = ()
    output_cf_attrs: ClassVar[Mapping[str, Mapping[str, str]]] = {}

    def __call__(
        self,
        nemo: NEMODataTree,
        *,
        add_cf_attrs: bool = True,
        keep_attrs: bool = False,
        **kwargs,
    ) -> xr.Dataset:
        """
        Execute NEMODiagnostic calculation.

        Parameters
        ----------
        nemo : NEMODataTree
            NEMODataTree containing required input variables.
        add_cf_attrs : bool, optional
            Whether to add CF attributes to variables in the output dataset.
            Default is True.
        keep_attrs : bool, optional
            Whether to retain existing variable attributes.
            Default is False.
        **kwargs
            Additional keyword arguments passed to the _compute method.

        Returns
        -------
        xr.Dataset
            Output dataset containing one or more diagnostic variables.
        """
        # -- Validate Inputs -- #
        self._validate_nemo_type(nemo)
        self._validate_inputs(nemo)

        # -- Compute Diagnostic -- #
        ds_out = self._compute(nemo=nemo, **kwargs)

        # -- Validate Output -- #
        if not isinstance(ds_out, xr.Dataset):
            raise TypeError("_compute() must return an xarray.Dataset.")

        # -- Apply Variable CF Metadata if Requested -- #
        if add_cf_attrs:
            self._add_variable_attrs(
                keep_attrs=keep_attrs,
                ds_out=ds_out
                )

        # -- Apply Global CF Metadata if Requested -- #
        self._add_global_attrs(
            ds_out=ds_out,
            runtime_kwargs=kwargs,
            add_cf_attrs=add_cf_attrs,
        )

        return ds_out

    @abstractmethod
    def _compute(self, nemo: NEMODataTree, **kwargs) -> xr.Dataset:
        """Implement the diagnostic calculation."""

    def _validate_nemo_type(self, nemo: NEMODataTree) -> None:
        """
        Validate NEMODataTree input.

        Parameters
        ----------
        nemo : NEMODataTree
            NEMODataTree to validate.

        Raises
        ------
        TypeError
            If not a NEMODataTree instance.
        """
        if not isinstance(nemo, NEMODataTree):
            raise TypeError("nemo must be a NEMODataTree object.")

    def _resolve_input_name(
        self,
        ds_grid: xr.Dataset,
        grid_name: str,
        var: InputVariable,
    ) -> str:
        """
        Resolve input variable names from aliases.

        Parameters
        ----------
        ds_grid : xr.Dataset
            Dataset containing the grid variables.
        grid_name : str
            Name of the grid in the NEMODataTree.
        var : InputVariable
            InputVariable object specifying the required variable and its aliases.

        Returns
        -------
        str
            The actual variable name found in the dataset.

        Raises
        ------
        ValueError
            If none of the candidate variable names are found in the dataset.
        """
        # -- Identify variable name from (name + aliases) -- #
        for var_name in (var.name, *var.aliases):
            if var_name in ds_grid.data_vars:
                return var_name

        raise ValueError(
            f"Missing required variable: '{var.name}' in nemo['{grid_name}']. "
            f"Expected variable names: {(var.name, *var.aliases)}."
        )

    def _validate_inputs(self, nemo: NEMODataTree) -> None:
        """
        Validate required input variables exist in NEMODataTree.

        Parameters
        ----------
        nemo : NEMODataTree
            NEMODataTree containing input variables to validate.

        Raises
        ------
        ValueError
            If any required grid, variable, or variable dimensions are missing.
        """
        # -- Initialise input variable mapping -- #
        self._inputs: dict[str, str] = {}

        for var in self.input_vars:
            # -- Required Grid Node Exists -- #
            if var.grid.startswith("/"):
                grid_name = var.grid
            else:
                grid_name = f"/{var.grid}"
            if grid_name not in nemo.groups:
                raise ValueError(f"Missing required grid: '{var.grid}' in NEMODataTree.")

            # -- Required Variable Exists --#
            ds_grid = nemo[grid_name]
            var_name = self._resolve_input_name(ds_grid, grid_name, var)
            self._inputs[var.name] = var_name

            # -- Required Variable Dimensions Exist --#
            if var.dims is not None:
                actual_dims = ds_grid[var_name].dims
                if actual_dims != var.dims:
                    raise ValueError(
                        f"Variable '{var.name}' in nemo['{grid_name}'] has dims: "
                        f"{actual_dims}, expected: {var.dims}."
                    )

    def _add_variable_attrs(
        self,
        keep_attrs: bool,
        ds_out: xr.Dataset
        ) -> None:
        """
        Add variable CF metadata attributes to the output dataset.

        Parameters
        ----------
        keep_attrs : bool
            Whether to retain the existing variable attributes in the output dataset.
        ds_out : xr.Dataset
            Output dataset containing diagnostic variables.
        """
        # -- Apply CF Metadata Attributes per Variable --#
        for var_name, attrs in self.output_cf_attrs.items():
            if var_name not in ds_out:
                warnings.warn(
                    f"CF metadata declared for missing output variable: '{var_name}'.",
                    stacklevel=2,
                )
            else:
                if not keep_attrs:
                    # Remove existing attributes:
                    ds_out[var_name].attrs.clear()
                ds_out[var_name].attrs.update(attrs)

    def _add_global_attrs(
        self,
        ds_out: xr.Dataset,
        runtime_kwargs: Mapping[str, object],
        add_cf_attrs: bool,
    ) -> None:
        """
        Add global CF metadata attributes to the output dataset.

        Parameters
        ----------
        ds_out : xr.Dataset
            Output dataset containing diagnostic variables.
        runtime_kwargs : Mapping[str, object]
            Runtime keyword arguments used for the diagnostic.
        add_cf_attrs : bool
            Whether to add CF metadata attributes to the output variables.
        keep_attrs : bool
            Whether to retain the existing variable attributes..
        """
        # -- Apply Global Attributes --#
        if self.name is not None:
            ds_out.attrs["nemo_diagnostic_name"] = self.name
        if self.description is not None:
            ds_out.attrs["nemo_diagnostic_description"] = self.description
        if self.version is not None:
            ds_out.attrs["nemo_diagnostic_version"] = self.version

        ds_out.attrs["nemo_diagnostic_runtime_kwargs"] = json.dumps(
            runtime_kwargs,
            sort_keys=True,
        )
        ds_out.attrs["nemo_diagnostic_add_cf_attrs"] = str(add_cf_attrs)
        ds_out.attrs["nemo_diagnostic_input_names"] = json.dumps(
            getattr(self, "_inputs", {}),
            sort_keys=True,
        )
