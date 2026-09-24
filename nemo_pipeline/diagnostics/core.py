"""
core.py

Description: Core diagnostic functions for NEMO Pipeline.

Created By: Ollie Tooth (oliver.tooth@noc.ac.uk)
Date Created: 03/11/2025
"""

# -- Import dependencies -- #
import gsw
import numpy as np
import xarray as xr
from nemo_cookbook import NEMODataTree
from nemo_cookbook.stats import compute_binned_statistic

from nemo_pipeline.diagnostics.base import InputVariable, NEMODiagnostic


# -- Core Diagnostics -- #
class extract_barents_sea_section(NEMODiagnostic):
    """
    Extract the Barents Sea hydrographic section.

    Diagnostic variables include:
    - velocity: velocity normal to the Barents Sea section
    - volume_transport: volume transport normal to the Barents Sea section
    - sigma0: potential density referenced to the sea surface
    """
    # ====== Diagnostic Properties ====== #
    name = "extract_barents_sea_section"
    description = "Extract the Barents Sea section from NEMO model output."
    version = "0.1.0"
    input_vars = (
        InputVariable("gridT", "thetao_con", ("time_counter", "k", "j", "i"), aliases=("votemper",)),
        InputVariable("gridT", "so_abs", ("time_counter", "k", "j", "i"), aliases=("vosaline",)),
        InputVariable("gridU", "uo", ("time_counter", "k", "j", "i"), aliases=("vozocrtx",)),
        InputVariable("gridV", "vo", ("time_counter", "k", "j", "i"), aliases=("vomecrty",)),
    )
    output_cf_attrs = {
        "velocity": {"long_name": "velocity normal to Barents Sea section", "units": "m s-1"},
        "volume_transport": {"long_name": "volume transport normal to Barents Sea section", "units": "m3 s-1"},
        "sigma0": {"long_name": "potential density referenced to the sea surface", "units": "kg m-3"}
        }
    # ====== Diagnostic Definition ====== #
    def _compute(self, nemo: NEMODataTree, include_eiv: bool = False) -> xr.Dataset:
        # --- Define Barents Sea Section Coordinates --- #
        lon_bsea = np.arange(18.0, 24.3, 0.1)
        lat_bsea = np.linspace(79.0, 70.0, len(lon_bsea))

        # -- Compute total velocity including optional eddy-induced component -- #
        if include_eiv:
            # Calculate total velocity = resolved + eddy-induced velocity (eiv):
            if ("uo_eiv" not in nemo["gridU"].data_vars) or ("vo_eiv" not in nemo["gridV"].data_vars):
                raise ValueError("variables 'uo_eiv' and 'vo_eiv' not found in NEMODataTree.")
            nemo["gridU/uo_total"] = nemo[f"gridU/{self._inputs['uo']}"] + nemo["gridU/uo_eiv"]
            nemo["gridV/vo_total"] = nemo[f"gridV/{self._inputs['vo']}"] + nemo["gridV/vo_eiv"]
        else:
            # Use resolved velocity only:
            nemo["gridU/uo_total"] = nemo[f"gridU/{self._inputs['uo']}"]
            nemo["gridV/vo_total"] = nemo[f"gridV/{self._inputs['vo']}"]

        # -- Extract Barents Sea section from NEMODataTree -- #
        ds_bdy = nemo.extract_section(
            lon=lon_bsea,
            lat=lat_bsea,
            uv_vars=["uo_total", "vo_total"],
            vars=[self._inputs["thetao_con"], self._inputs["so_abs"]],
            dom='.',
            )

        # Add potential density referenced to the sea surface:
        ds_bdy['sigma0'] = gsw.density.sigma0(CT=ds_bdy[self._inputs['thetao_con']], SA=ds_bdy[self._inputs['so_abs']])
        ds_bdy['sigma0'].name = 'sigma0'

        # Add volume transport normal to BSea section:
        ds_bdy['volume_transport'] = (
            ds_bdy['velocity'] * ds_bdy['e1b'] * ds_bdy['e3b']
            ).rename('volume_transport')

        return ds_bdy


class extract_gsr_section(NEMODiagnostic):
    """
    Extract the Greenland Scotland Ridge (GSR) hydrographic section.

    Diagnostic variables include:
    - velocity: velocity normal to the GSR section
    - volume_transport: volume transport normal to the GSR section
    - sigma0: potential density referenced to the sea surface
    - moc_gsr: GSR diapycnal overturning stream function
    """
    # ====== Diagnostic Properties ====== #
    name = "extract_gsr_section"
    description = "Extract the Greenland Scotland Ridge (GSR) section from NEMO model output."
    version = "0.1.0"
    input_vars = (
        InputVariable("gridT", "thetao_con", ("time_counter", "k", "j", "i"), aliases=("votemper",)),
        InputVariable("gridT", "so_abs", ("time_counter", "k", "j", "i"), aliases=("vosaline",)),
        InputVariable("gridU", "uo", ("time_counter", "k", "j", "i"), aliases=("vozocrtx",)),
        InputVariable("gridV", "vo", ("time_counter", "k", "j", "i"), aliases=("vomecrty",)),
    )
    output_cf_attrs = {
        "velocity": {"long_name": "velocity normal to Greenland Scotland Ridge (GSR) section", "units": "m s-1"},
        "volume_transport": {"long_name": "volume transport normal to Greenland Scotland Ridge (GSR) section", "units": "m3 s-1"},
        "sigma0": {"long_name": "potential density referenced to the sea surface", "units": "kg m-3"},
        "moc_gsr": {"long_name": "GSR diapycnal overturning stream function", "units": "m3 s-1"}
        }
    # ====== Diagnostic Definition ====== #
    def _compute(self, nemo: NEMODataTree, include_eiv: bool = False) -> xr.Dataset:

        # -- Define GSR section coordinates -- #
        # Open Latrabjarg array coords from gridded observations dataset:
        ds_latrabjarg = xr.open_zarr("https://noc-msm-o.s3-ext.jc.rl.ac.uk/ocean-obs/Latrabjarg/Latrabjarg_section_climatology_1990_2012/")

        lon_gsr = np.concatenate([np.array([-33.70]), ds_latrabjarg['longitude'].values, np.array([-23.81, -22.04, -21.09, -14.22, -6.90, -3.73])])
        lat_gsr = np.concatenate([np.array([67.35]), ds_latrabjarg['latitude'].values, np.array([65.45, 65.71, 65.03, 65.10, 62.20, 58.32])])

        # -- Compute total velocity including optional eddy-induced component -- #
        if include_eiv:
            # Calculate total velocity = resolved + eddy-induced velocity (eiv):
            if ("uo_eiv" not in nemo["gridU"].data_vars) or ("vo_eiv" not in nemo["gridV"].data_vars):
                raise ValueError("variables 'uo_eiv' and 'vo_eiv' not found in NEMODataTree.")
            nemo["gridU/uo_total"] = nemo[f"gridU/{self._inputs['uo']}"] + nemo["gridU/uo_eiv"]
            nemo["gridV/vo_total"] = nemo[f"gridV/{self._inputs['vo']}"] + nemo["gridV/vo_eiv"]
        else:
            # Use resolved velocity only:
            nemo["gridU/uo_total"] = nemo[f"gridU/{self._inputs['uo']}"]
            nemo["gridV/vo_total"] = nemo[f"gridV/{self._inputs['vo']}"]

        # -- Extract GSR section from NEMODataTree -- #
        ds_bdy = nemo.extract_section(
            lon=lon_gsr,
            lat=lat_gsr,
            uv_vars=["uo_total", "vo_total"],
            vars=[self._inputs["thetao_con"], self._inputs["so_abs"]],
            dom='.',
            )

        # Add potential density referenced to the sea surface:
        ds_bdy['sigma0'] = gsw.density.sigma0(CT=ds_bdy[self._inputs['thetao_con']], SA=ds_bdy[self._inputs['so_abs']])
        ds_bdy['sigma0'].name = 'sigma0'

        # Add volume transport normal to GSR section:
        ds_bdy['volume_transport'] = (
            ds_bdy['velocity'] * ds_bdy['e1b'] * ds_bdy['e3b']
            ).rename('volume_transport')

        # -- Diapycnal Overturning Stream Function -- #
        # Define potential density bins:
        sigma0_bins = np.arange(20, 29, 0.01)

        # Compute GSR diapycnal overturning stream function:
        ds_bdy['moc_gsr'] = compute_binned_statistic(vars=[ds_bdy['sigma0']],
                                                     values=ds_bdy['volume_transport'],
                                                     keep_dims=['time_counter'],
                                                     bins=[sigma0_bins],
                                                     statistic='nansum',
                                                     mask=None
                                                     ).cumsum(dim='sigma0_bins')

        return ds_bdy

class extract_osnap_section(NEMODiagnostic):
    """
    Extract OSNAP (Overturning in the Subpolar North Atlantic Program) hydrographic section.

    Diagnostic variables include:
    - velocity: velocity normal to the OSNAP section
    - volume_transport: volume transport normal to the OSNAP section
    - sigma0: potential density referenced to the sea surface
    - moc_total: OSNAP Total diapycnal overturning stream function
    - moc_east: OSNAP East diapycnal overturning stream function
    - moc_west: OSNAP West diapycnal overturning stream function
    """
    # ====== Diagnostic Properties ====== #
    name = "extract_osnap_section"
    description = "Extract the Overturning in the Subpolar North Atlantic Program (OSNAP) section from NEMO model output."
    version = "0.1.0"
    input_vars = (
        InputVariable("gridT", "thetao_con", ("time_counter", "k", "j", "i"), aliases=("votemper",)),
        InputVariable("gridT", "so_abs", ("time_counter", "k", "j", "i"), aliases=("vosaline",)),
        InputVariable("gridU", "uo", ("time_counter", "k", "j", "i"), aliases=("vozocrtx",)),
        InputVariable("gridV", "vo", ("time_counter", "k", "j", "i"), aliases=("vomecrty",)),
    )
    output_cf_attrs = {
        "velocity": {"long_name": "velocity normal to OSNAP section", "units": "m s-1"},
        "volume_transport": {"long_name": "volume transport normal to OSNAP section", "units": "m3 s-1"},
        "sigma0": {"long_name": "potential density referenced to the sea surface", "units": "kg m-3"},
        "moc_total": {"long_name": "OSNAP Total diapycnal overturning stream function", "units": "m3 s-1"},
        "moc_east": {"long_name": "OSNAP East diapycnal overturning stream function", "units": "m3 s-1"},
        "moc_west": {"long_name": "OSNAP West diapycnal overturning stream function", "units": "m3 s-1"}
        }
    # ====== Diagnostic Definition ====== #
    def _compute(self, nemo: NEMODataTree, include_eiv: bool = False) -> xr.Dataset:

        # -- Define OSNAP section coordinates -- #
        # Open OSNAP coords from gridded observations dataset:
        ds_osnap = xr.open_zarr("https://noc-msm-o.s3-ext.jc.rl.ac.uk/ocean-obs/OSNAP/OSNAP_Gridded_TSV_201408_202006_2023")
        # Define OSNAP section coordinates (adding final land point - UK):
        lon_osnap = np.concatenate([ds_osnap['LONGITUDE'].values, np.array([-4.0])])
        lat_osnap = np.concatenate([ds_osnap['LATITUDE'].values, np.array([56.0])])

        # -- Compute total velocity including optional eddy-induced component -- #
        if include_eiv:
            # Calculate total velocity = resolved + eddy-induced velocity (eiv):
            if ("uo_eiv" not in nemo["gridU"].data_vars) or ("vo_eiv" not in nemo["gridV"].data_vars):
                raise ValueError("variables 'uo_eiv' and 'vo_eiv' not found in NEMODataTree.")
            nemo["gridU/uo_total"] = nemo[f"gridU/{self._inputs['uo']}"] + nemo["gridU/uo_eiv"]
            nemo["gridV/vo_total"] = nemo[f"gridV/{self._inputs['vo']}"] + nemo["gridV/vo_eiv"]
        else:
            # Use resolved velocity only:
            nemo["gridU/uo_total"] = nemo[f"gridU/{self._inputs['uo']}"]
            nemo["gridV/vo_total"] = nemo[f"gridV/{self._inputs['vo']}"]

        # -- Extract OSNAP section from NEMODataTree -- #
        ds_bdy = nemo.extract_section(
            lon=lon_osnap,
            lat=lat_osnap,
            uv_vars=["uo_total", "vo_total"],
            vars=[self._inputs["thetao_con"], self._inputs["so_abs"]],
            dom='.',
            )

        # Add potential density referenced to the sea surface:
        ds_bdy['sigma0'] = gsw.density.sigma0(CT=ds_bdy[self._inputs['thetao_con']], SA=ds_bdy[self._inputs['so_abs']])
        ds_bdy['sigma0'].name = 'sigma0'

        # Add volume transport normal to OSNAP section:
        ds_bdy['volume_transport'] = (
            ds_bdy['velocity'] * ds_bdy['e1b'] * ds_bdy['e3b']
            ).rename('volume_transport')

        # -- Diapycnal Overturning Stream Functions -- #
        # Define potential density bins:
        sigma0_bins = np.arange(20, 29, 0.01)

        # Compute Total OSNAP diapycnal overturning stream function:
        ds_bdy['moc_total'] = compute_binned_statistic(vars=[ds_bdy['sigma0']],
                                                       values=ds_bdy['volume_transport'],
                                                       keep_dims=['time_counter'],
                                                       bins=[sigma0_bins],
                                                       statistic='nansum',
                                                       mask=None
                                                       ).cumsum(dim='sigma0_bins')

        # Determine index to split OSNAP West & OSNAP East sections:
        station_OWest_OEast = ds_bdy['bdy'].where(ds_bdy['glamb'] <= -44).max()

        # OSNAP East diapycnal overturning stream function:
        mask_OEast = ds_bdy['bdy'] >= station_OWest_OEast
        ds_bdy['moc_east'] = compute_binned_statistic(vars=[ds_bdy['sigma0']],
                                                      values=ds_bdy['volume_transport'],
                                                      keep_dims=['time_counter'],
                                                      bins=[sigma0_bins],
                                                      statistic='nansum',
                                                      mask=mask_OEast
                                                      ).cumsum(dim='sigma0_bins')

        # OSNAP West diapycnal overturning stream function:
        mask_OWest = ds_bdy['bdy'] < station_OWest_OEast
        ds_bdy['moc_west'] = compute_binned_statistic(vars=[ds_bdy['sigma0']],
                                                      values=ds_bdy['volume_transport'],
                                                      keep_dims=['time_counter'],
                                                      bins=[sigma0_bins],
                                                      statistic='nansum',
                                                      mask=mask_OWest
                                                      ).cumsum(dim='sigma0_bins')

        return ds_bdy


class extract_zonal_section(NEMODiagnostic):
    """
    Extract approximately zonal hydrographic section.

    Diagnostic variables include:
    - velocity: velocity normal to the OSNAP section
    - volume_transport: volume transport normal to the OSNAP section
    - sigma0: potential density referenced to the sea surface
    """
    # ====== Diagnostic Properties ====== #
    name = "extract_zonal_section"
    description = "Extract an approximately zonal hydrographic section from NEMO model output."
    version = "0.1.0"
    input_vars = (
        InputVariable("gridT", "thetao_con", ("time_counter", "k", "j", "i"), aliases=("votemper",)),
        InputVariable("gridT", "so_abs", ("time_counter", "k", "j", "i"), aliases=("vosaline",)),
        InputVariable("gridV", "vo", ("time_counter", "k", "j", "i"), aliases=("vomecrty",)),
    )
    output_cf_attrs = {
        "velocity": {"long_name": "meridional velocity normal to zonal section", "units": "m s-1"},
        "volume_transport": {"long_name": "meridional volume transport normal to zonal section", "units": "m3 s-1"},
        "sigma0": {"long_name": "potential density referenced to the sea surface", "units": "kg m-3"},
        }
    # ====== Diagnostic Definition ====== #
    def _compute(
        self,
        nemo: NEMODataTree,
        lat: float, 
        lon_min: float,
        lon_max: float,
        u_vars: list | None = None,
        scalar_vars: list | None = None,
        add_sigma0: bool = False,
        ) -> xr.Dataset:
        # -- Extract the zonal section from the NEMO model data -- #
        ds_bdy = nemo.extract_zonal_section(lat=lat,
                                            lon_min=lon_min,
                                            lon_max=lon_max,
                                            u_vars=u_vars,
                                            scalar_vars=scalar_vars,
                                            dom='.'
                                            )

        # Add potential density referenced to the sea surface if requested:
        if add_sigma0:
            ds_bdy['sigma0'] = gsw.density.sigma0(CT=ds_bdy[self._inputs['thetao_con']], SA=ds_bdy[self._inputs['so_abs']])
            ds_bdy['sigma0'].name = 'sigma0'

        # Add volume transport normal to OSNAP section:
        ds_bdy['volume_transport'] = (
            ds_bdy[self._inputs['vo']] * ds_bdy['e1b'] * ds_bdy['e3b']
            ).rename('volume_transport')

        return ds_bdy
