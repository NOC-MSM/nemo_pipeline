"""
pipeline.py

Description: Pipeline functions for NEMO Pipeline package.

Created By: Ollie Tooth (oliver.tooth@noc.ac.uk)
"""

# -- Import Dependencies -- #
import logging

from nemo_pipeline.input import (
    _create_chunk_dicts,
    _create_grid_filepaths,
    _create_variable_lists,
    create_nemodatatree,
    open_cmorised_datasets,
    open_nemo_datasets,
)
from nemo_pipeline.output import save_nemo_diagnostics
from nemo_pipeline.utils import load_config, load_diagnostic

logger = logging.getLogger(__name__)

# -- Define Pipeline Functions -- #
def run_nemo_pipeline(
    args: dict
    ) -> None:
    """
    Run NEMO Pipeline using specified config .ini file.

    Pipeline Steps:
    1. Read & validate config .ini file.
    2. Open NEMO model domain & grid datasets.
    3. Create NEMODataTree from NEMO datasets.
    4. Calculate NEMO offline diagnostic(s).
    5. Write NEMO diagnostic(s) to output file.

    Parameters:
    -----------
    args : dict
        Command line arguments.
    """
    # === Inputs === #
    logger.info("\n\n==== Inputs ====")
    # Load config .toml file:
    config = load_config(args=args)
    logger.info(f"✔ Completed: Read & validated config file -> {args['config_file']}")

    # Open NEMO model domain & grid datasets:
    if config['inputs']['cmorised']:
        logger.info("⧗ In Progress: Reading CMORISED NEMO model domain & grid datasets...")
        d_nemo = open_cmorised_datasets(config=config, args=args)
    else:
        logger.info("⧗ In Progress: Reading NEMO model domain & grid datasets...")
        d_nemo = open_nemo_datasets(config=config, args=args)
    logger.info("✔ Completed: Reading NEMO model domain & grid datasets")

    # Create NEMODataTree object:
    logger.info("⧗ In Progress: Constructing NEMODataTree from NEMO datasets...")
    nemo = create_nemodatatree(d_nemo=d_nemo,
                               iperio=config['inputs']['iperio'],
                               nftype=config['inputs']['nftype'],
                               read_mask=config['inputs']['read_mask'],
                               linssh=config['inputs']['linssh'],
                               vco=config['inputs']['vco'],
                               vco_ref=config['inputs']['vco_ref'],
                               maskcs=config['inputs']['maskcs'],
                               keep_dom_vars=config['inputs']['keep_dom_vars'],
                               )
    logger.info("✔ Completed: Constructed NEMODataTree from NEMO datasets")

    # === Diagnostics === #
    logger.info("\n\n==== Diagnostics ====")
    # Calculate specified NEMO offline diagnostic(s):
    d_diag = config['diagnostics']['diagnostic']
    diag_func = load_diagnostic(
        module_name=d_diag['module'],
        function_name=d_diag['function']
    )
    logger.info(f"⧗ In Progress: Calculating NEMO offline diagnostic -> {d_diag['function']}()...")
    ds_diag = diag_func(nemo=nemo, **config['diagnostics']['kwargs'])
    logger.info(f"✔ Completed: Calculated NEMO offline diagnostic -> {d_diag['function']}()")

    # === Outputs === #
    logger.info("\n\n==== Outputs ====")
    logger.info(f"⧗ In Progress: Saving NEMO diagnostic(s) to {config['outputs']['format']} file...")

    # Write NEMO Pipeline output dataset to file:
    output_filepath = save_nemo_diagnostics(
        ds_out=ds_diag,
        output_dir=config['outputs']['output_dir'],
        output_name=config['outputs']['output_name'],
        file_format=config['outputs']['format'],
        date_format=config['outputs']['date_format'],
        chunks=config['outputs']['chunks']
        )
    logger.info(f"✔ Completed: Saved NEMO diagnostic(s) to file -> {output_filepath}")

    # Close all files associated with NEMODataTree:
    nemo.close()
    logger.info("✔ Completed: Closed all netcdf files associated with NEMODataTree.")


def describe_nemo_pipeline(
    args: dict
    ) -> str:
    """
    Describe & validate NEMO Pipeline using config.

    Parameters:
    -----------
    args : dict
        Command line arguments.

    Returns:
    --------
    str
        Description of NEMO Pipeline package.
    """
    logger.info("\n\n==== Inputs ====")
    # Read config file:
    config = load_config(args=args)
    logger.info(f"◉ Read & validated config file --> {args['config_file']}")

    # NEMO model domain dataset:
    logger.info("◉ Read NEMO model domain & grid datasets:")
    inputs = config["inputs"]
    domain_filepath = inputs.get("domain_filepath", None)
    logger.info(f"  ▣ Open NEMO model domain_cfg dataset --> {domain_filepath}")

    # NEMO model grid filepaths & variables:
    grid_filepaths = _create_grid_filepaths(config=config, args=args)
    grid_variables = _create_variable_lists(config=config)
    grid_chunks = _create_chunk_dicts(config=config)
    for grid in grid_filepaths:
        filepath = grid_filepaths[grid]
        var_names = grid_variables[grid]
        if filepath is not None:
            if config['inputs']['cmorised']:
                logger.info(f"  ▣ Create NEMO model grid dataset from CMORISED variables {var_names} --> {filepath} with chunks {grid_chunks[grid]}")
            else:
                logger.info(f"  ▣ Open {var_names} from NEMO model grid dataset --> {filepath} with chunks {grid_chunks[grid]}")

    # NEMODataTree:
    logger.info("◉ Create NEMODataTree from NEMO datasets using:")
    logger.info(f"  ▣ iperio = {config['inputs']['iperio']}")
    logger.info(f"  ▣ nftype = {config['inputs']['nftype']}")
    logger.info(f"  ▣ read_mask = {config['inputs']['read_mask']}")
    logger.info(f"  ▣ linssh = {config['inputs']['linssh']}")
    logger.info(f"  ▣ vco = {config['inputs']['vco']}")
    logger.info(f"  ▣ vco_ref = {config['inputs']['vco_ref']}")
    logger.info(f"  ▣ maskcs = {config['inputs']['maskcs']}")

    logger.info("\n\n==== Diagnostics ====")
    d_diag = config['diagnostics']['diagnostic']
    logger.info(f"◉ Calculate NEMO offline diagnostic --> {d_diag['function']}({config['diagnostics']['kwargs']})")

    logger.info("\n\n==== Outputs ====")
    logger.info(f"◉ Save NEMO diagnostic(s) to {config['outputs']['format']} file:")
    # Parse config chunking str into dict:
    logger.info(f"  ▣ Output Directory = {config['outputs']['output_dir']}")
    logger.info(f"  ▣ Output Dataset Chunks = {config['outputs']['chunks']}")
    # Determine output file name:
    if config['outputs']['format'] == "netcdf":
        extension = "nc"
    else:
        extension = "zarr"
    logger.info(f"  ▣ Output File Name = {config['outputs']['output_name']}_YYYY-MM_YYYY-MM.{extension}")
