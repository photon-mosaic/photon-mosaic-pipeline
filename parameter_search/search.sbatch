#!/bin/bash
# Run the parameter search on the cluster, with its inputs in a YAML file.
#
# From the root of the photon-mosaic-pipeline repository:
#
#   sbatch parameter_search/search.sbatch parameter_search/inputs.yaml
#
# The search's report, tables, figures and chosen config are saved in the
# project's parameter-search/<subject>_<session>_<date>/ folder, next to its
# rawdata/ and derivatives/ folders. Run it again with chosen runs set in the
# inputs file to redo only what depends on them: finished runs are reused.

#SBATCH --job-name=parameter-search
#SBATCH --partition=gpu
#SBATCH --gres=gpu:1
#SBATCH --cpus-per-task=8
#SBATCH --mem=64G
#SBATCH --time=12:00:00
#SBATCH --output=parameter_search_%j.log

set -euo pipefail

INPUTS=$(realpath "${1:?Give the inputs file: sbatch parameter_search/search.sbatch <inputs.yaml>}")

# The conda environment needs photon-mosaic-pipeline and photon-mosaic's dev
# version. Load conda the way your cluster needs, e.g.
# module load miniconda
source "$(conda info --base)/etc/profile.d/conda.sh"
conda activate photon-mosaic-pipeline

cd "$SLURM_SUBMIT_DIR"
python parameter_search/search.py "$INPUTS"
