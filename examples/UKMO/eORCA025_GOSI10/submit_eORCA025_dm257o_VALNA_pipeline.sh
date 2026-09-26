#!/bin/bash

set -euo pipefail
# ================================================================
# submit_eORCA025_dm257o_VALNA_pipeline.sh
#
# Description: Run NEMO Pipeline to compute the UKMO VALNA
# validation diagnostics from the eORCA025_dm257o
# simulation.
#
# Created By: Ollie Tooth (oliver.tooth@noc.ac.uk)
# Created On: 2026-09-26
# ================================================================

# -- Input arguments to NEMO Pipeline -- #
# Define filepaths:
config_file=eORCA025_dm257o_VALNA_config.toml
log_file=eORCA025_dm257o_VALNA_pipeline.log

# -- Python Environment -- #
# Activate miniconda environment:
source ~/miniforge3/bin/activate
conda activate env_nemo

# -- Run NEMO Pipeline CLI -- #
# nemo_pipeline describe $config_file --log $log_file --input-pattern 1958
# nemo_pipeline run $config_file --log $log_file --input-pattern 1958
nemo_pipeline submit $config_file --log $log_file --submit
