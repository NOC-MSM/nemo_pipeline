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


class compute_valna_diagnostics(NEMODiagnostic):
    """
    Compute UKMO MARINE_VAL VALNA (North Atlantic Ocean) validation diagnostics.

    Diagnostic variables include:
    - Gulf Stream separation latitude (degrees North)
    - NAC latitude (degrees North)
    - Labrador Sea Sea Surface Salinity (g kg-1)
    - Labrador Sea Mixed Layer Depth (m)
    - North Atlantic Subpolar Gyre Strength (Sv)
    - North Atlantic Subpolar Gyre Heat Content (J)
    """
    # ====== Diagnostic Properties ====== #
    name = "compute_valna_diagnostics"
    description = "Compute UKMO MARINE_VAL VALNA (North Atlantic Ocean) validation diagnostics."
    version = "0.1.0"
    input_vars = (
        InputVariable("gridT", "bathymetry", ("j", "i"), aliases=("bathy_metry",)),
        InputVariable("gridT", "tos_con", ("time_counter", "j", "i"), aliases=("tos",)),
        InputVariable("gridT", "sos_abs", ("time_counter", "j", "i"), aliases=("sos",)),
        InputVariable("gridT", "somxzint1", ("time_counter", "j", "i"), aliases=("somxl010",)),
        InputVariable("gridT", "thetao_con", ("time_counter", "k", "j", "i"), aliases=("votemper",)),
        InputVariable("gridT", "e3t", ("time_counter", "k", "j", "i")),
        InputVariable("gridV", "vo", ("time_counter", "k", "j", "i"), aliases=("vomecrty",)),
        InputVariable("gridV", "e3v", ("time_counter", "k", "j", "i")),
    )
    output_cf_attrs = {
        "gs_latitude": {"long_name": "Gulf Stream separation latitude (15°C isotherm)", "units": "degrees North"},
        "nac_latitude": {"long_name": "North Atlantic Current latitude (10°C isotherm)", "units": "degrees North"},
        "labsea_sss": {"long_name": "Labrador Sea Sea Surface Salinity", "units": "g kg-1"},
        "labsea_mld": {"long_name": "Labrador Sea Mixed Layer Depth", "units": "m"},
        "nwf_sst": {"long_name": "Newfoundland Sea Sea Surface Temperature", "units": "°C"},
        "na_spg_strength": {"long_name": "North Atlantic Subpolar Gyre Strength", "units": "Sv"},
        "na_spg_ohc": {"long_name": "North Atlantic Subpolar Gyre Heat Content", "units": "J"},
        "psi_moc_rapid": {"long_name": "RAPID 26.5N Meridional Overturning Circulation Streamfunction", "units": "Sv"},
        "moc_rapid": {"long_name": "RAPID 26.5N Maximum Meridional Overturning Circulation", "units": "Sv"},
        "oht_rapid": {"long_name": "RAPID 26.5N Meridional Ocean Heat Transport", "units": "PW"},
        }
    # ====== Diagnostic Definition ====== #
    def _compute(
        self,
        nemo: NEMODataTree,
        rho0: float = 1020,
        c_p: float = 4000,
        ) -> xr.Dataset:
        # ==== Define Output Dataset ==== #
        ds_out = xr.Dataset()

        # ==== Gulf Stream Separation Latitude ==== #
        # Add geographical indexing to T-points:
        nemo_geo = nemo.add_geoindex(grid="gridT")

        # Identify k-index corresponding to 200m:
        k_200m = (nemo_geo["gridT/deptht"] <= 200).argmin(dim="k")
        # Identify i-index corresponding to -72degE:
        i_GS = nemo_geo["gridT"].dataset.sel(glamt=-72, gphit=0, method="nearest")["i"].values

        # Identify j-index corresponding to the minimum latitude limit:
        j_min = nemo_geo["gridT"].dataset.sel(glamt=-72, gphit=0, method="nearest")["j"].values
        # Identify j-index corresponding to 15degC at 200m depth and i-index i_GS:
        j_15C = (
            abs(nemo_geo[f"gridT/{self._inputs['thetao_con']}"].sel(k=k_200m+1, i=i_GS, j=slice(j_min, None)).data - 15)
            ).argmin(dim="j")

        # Latitude corresponding to the Gulf Stream separation (15degC isotherm at -72degE & 200m depth) [degN]:
        ds_out["gs_latitude"] = nemo_geo["gridT/gphit"].sel(j=j_min + j_15C, i=i_GS)
        ds_out["gs_latitude"].name = "gs_latitude"

        # ==== North Atlantic Current Latitude ==== #
        # Identify k-index corresponding to 50m:
        k_50m = (nemo_geo["gridT/deptht"] <= 50).argmin(dim="k")

        # Identify i-index corresponding to -41degE:
        i_NAC = nemo_geo["gridT"].dataset.sel(glamt=-41, gphit=0, method="nearest")["i"].values

        # Identify j-index corresponding to the minimum latitude limit:
        j_min = nemo_geo["gridT"].dataset.sel(glamt=-41, gphit=0, method="nearest")["j"].values

        # Identify j-index corresponding to 10degC at 50m depth and i-index i_NAC:
        j_10C = (
            abs(nemo_geo[f"gridT/{self._inputs['thetao_con']}"].sel(k=k_50m+1, i=i_NAC, j=slice(j_min, None)).data - 10)
            ).argmin(dim="j")

        # Latitude corresponding to the North Atlantic Current separation (10degC isotherm at -41degE & 50m depth) [degN]:
        ds_out["nac_latitude"] = nemo_geo["gridT/gphit"].sel(j=j_min + j_10C, i=i_NAC)
        ds_out["nac_latitude"].name = "nac_latitude"

        # ==== Labrador Sea Sea Surface Salinity ==== #
        # Define bounding box for the Labrador Sea:
        bbox_LSea = (-60.0, -50.0, 55.0, 62.0)

        # Compute area-weighted mean of sea surface salinity [g kg-1]:
        ds_out["labsea_sss"] = (
            nemo[f"gridT/{self._inputs['sos_abs']}"]
            .clip(bbox=bbox_LSea)
            .weighted_mean(dims=["i", "j"])
        ).data
        ds_out["labsea_sss"].name = "labsea_sss"

        # === Labrador Sea March Mixed Layer Depth === #
        # Define bathymetry mask for the Labrador Sea interior (T-points):
        mask_LSea_gridT = nemo[f"gridT/{self._inputs['bathymetry']}"].clip(bbox=bbox_LSea) >= 1000

        # Compute area-weighted mean of mixed layer depth for March [m]:
        ds_out["labsea_mld"] = (
            nemo[f"gridT/{self._inputs['somxzint1']}"]
            .clip(bbox=bbox_LSea)
            .apply_mask(mask=mask_LSea_gridT.data)
            .weighted_mean(dims=["i", "j"])
            ).data
        ds_out["labsea_mld"].name = "labsea_mld"

        # === Newfoundland Sea Sea Surface Temperature === #
        # Define bounding box for off the Newfoundland coastline:
        bbox_nwf = (-43.0, -37.0, 45.0, 50.0)

        # Compute area-weighted mean of sea surface temperature for the Newfoundland Sea [degC]:
        ds_out["nwf_sst"] = (
            nemo[f"gridT/{self._inputs['tos_con']}"]
            .clip(bbox=bbox_nwf)
            .weighted_mean(dims=["i", "j"])
        ).data
        ds_out["nwf_sst"].name = "nwf_sst"

        # === North Atlantic Subpolar Gyre Strength === #
        # Define bounding box for the North Atlantic Subpolar Gyre:
        bbox_SPG = (-60.0, -20.0, 48.0, 72.0)  # (W, E, S, N)

        # Define bathymetry mask for the North Atlantic Subpolar Gyre interior (V-points):
        mask_SPG_gridV = nemo[f"gridT/{self._inputs['bathymetry']}"].interp_to(to="V").clip(bbox=bbox_SPG) >= 1000

        # Compute global barotropic stream function [m3 s-1]:
        bsf_global = nemo[f"gridV/{self._inputs['vo']}"].integral(dims=["i", "k"], cum_dims=["i"], dir="+1")

        # Compute Subpolar Gyre Strength as the minimum of the clipped global barotropic stream function [Sv]:
        ds_out["na_spg_strength"] = - (1E-6 * (
            bsf_global
            .clip(bbox=bbox_SPG)
            .apply_mask(mask=mask_SPG_gridV.data)
            .min(dim=["i", "j"])
            )).data
        ds_out["na_spg_strength"].name = "na_spg_strength"

        # === North Atlantic Subpolar Gyre Heat Content === #
        # Define bathymetry mask for the North Atlantic Subpolar Gyre interior (T-points):
        mask_SPG_gridT = nemo[f"gridT/{self._inputs['bathymetry']}"].clip(bbox=bbox_SPG) >= 1000

        # Compute North Atlantic Subpolar Gyre Heat Content [J]:
        ds_out["na_spg_ohc"] = (rho0 * c_p * (
            nemo[f"gridT/{self._inputs['thetao_con']}"]
            .clip(bbox=bbox_SPG)
            .apply_mask(mask=mask_SPG_gridT.data)
            .integral(dims=["i", "j", "k"])
            )).data
        ds_out["na_spg_ohc"].name = "na_spg_ohc"

        # === RAPID 26.5N AMOC & OHT === #
        # Extract the RAPID-MOCHA array from the NEMO model data:
        ds_rapid = nemo.extract_zonal_section(lat=26.5,
                                              lon_min=-82.0,
                                              lon_max=-10.0,
                                              u_vars=None,
                                              scalar_vars=[self._inputs['thetao_con']],
                                              dom='.'
                                              )

        # Define grid cell face area variables (m2):
        ds_rapid["area"] = ds_rapid["e3b"] * ds_rapid["e1b"]
        # Calculate volume transport = seawater velocity x grid cell face area [m3/s]:
        ds_rapid["vto"] = ds_rapid[self._inputs["vo"]] * ds_rapid["area"]

        # Calculate compensation volume transport = - net volume transport across the RAPID-MOCHA array [m3/s]:
        ds_rapid["vto_comp"] = -ds_rapid["vto"].sum(dim=["k", "bdy"])
        # Calculate uniform compensation velocity = - net volume transport / total grid cell face area [m/s]:
        ds_rapid["vo_comp"] = ds_rapid["bmask"] * (ds_rapid["vto_comp"] / ds_rapid["area"].sum(dim=["k", "bdy"]))

        # Calculate adjusted seawater velocity [m/s]:
        ds_rapid["vo_adj"] = ds_rapid[self._inputs["vo"]] + ds_rapid["vo_comp"]
        # Calculate adjusted volume transport [m3/s]:
        ds_rapid["vto_adj"] = ds_rapid["vo_adj"] * ds_rapid["area"]

        # Calculate RAPID AMOC streamfunction [Sv]:
        ds_out["psi_moc_rapid"] = 1E-6 * ds_rapid["vto_adj"].sum(dim=["bdy"]).cumsum(dim="k")
        ds_out["psi_moc_rapid"].name = "psi_moc_rapid"

        # Calculate RAPID AMOC strength [Sv]:
        ds_out["moc_rapid"] = ds_out["psi_moc_rapid"].max(dim="k")
        ds_out["moc_rapid"].name = "moc_rapid"

        # Calculate RAPID meridional heat transport [PW]:
        ds_out["oht_rapid"] = (
            1E-15 * rho0 * c_p * (ds_rapid[self._inputs["thetao_con"]] * ds_rapid["vto_adj"]).sum(dim=["k", "bdy"])
            )
        ds_out["oht_rapid"].name = "oht_rapid"

        return ds_out
