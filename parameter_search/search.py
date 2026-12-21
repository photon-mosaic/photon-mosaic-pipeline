"""Search the settings of photon-mosaic-pipeline on the start of one session.

Tries settings for the pipeline's motion correction, cell detection and trace
extraction (neuropil, fluorescence, dF/F) on the first frames of a session,
read from its raw TIFFs, scores each run, and saves a report, the
tables, the figures and the chosen config in a parameter-search folder of
the project, next to its rawdata and derivatives folders::

    <project>/parameter-search/<subject>_<session>_<date>/
        README.md      the report: chosen settings, tables, figures, caveats
        config.yaml    the pipeline's config with the chosen settings
        inputs.yaml    the inputs of this search
        motion_correction.csv, detection.csv, traces.csv
        figures/*.png

Run it with the inputs in a YAML file (see parameter_search/inputs.yaml)::

    python parameter_search/search.py parameter_search/inputs.yaml

The stages run in order, each on the chosen run of the one before. Within a
stage, each run changes one setting from a baseline. Every run uses the
pipeline's own functions, so the chosen settings behave the same in the
pipeline.

The frames used are copied once per channel into ``output_root`` and read
from there: the ScanImage reader reads every frame's header each time it
opens a file, which is slow for a large file on a network drive.

Finished runs are saved in ``output_root`` and reused, so running the search
again with ``chosen_*`` set in the inputs only redoes what depends on them.
Motion correction saves only each run's motion, a few MB, and scores it on a
registered view computed as frames are read; only the chosen run's registered
movie is written out, for detection.
"""

import argparse
import gc
import inspect
import itertools
import json
import math
import pickle
import shutil
import sys
import textwrap
import time
import warnings
from importlib.metadata import version
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import scipy.sparse  # noqa: E402
import sparse  # noqa: E402
import yaml  # noqa: E402
from photon_mosaic import create_roi_analyzer, load  # noqa: E402
from photon_mosaic.core import Motion  # noqa: E402
from photon_mosaic.preprocessing import (  # noqa: E402
    compute_motion,
    register_motion,
)
from scipy.stats import skew  # noqa: E402

from photon_mosaic_pipeline.paths_selection import (
    find_raw_data_paths,  # noqa: E402
)
from photon_mosaic_pipeline.rules.motion_correction_run import (  # noqa: E402
    read_session,
)
from photon_mosaic_pipeline.rules.roi_analyzer_run import (  # noqa: E402
    compute_extension,
    create_analyzer_with_neuropil,
)
from photon_mosaic_pipeline.rules.segmentation_run import (  # noqa: E402
    _common_range,
    detect_rois,
)

# photon-mosaic accepts a few settings it doesn't use yet, and only warns: make
# that an error, so such a run can't silently repeat its base run
warnings.filterwarnings(
    "error", message=r".* is not used by the .* backend yet"
)

REPOSITORY = Path(__file__).resolve().parents[1]

# The inputs and their values when the inputs file leaves them out
DEFAULT_INPUTS = {
    # The NeuroBlueprint project of the recording (the folder with rawdata/)
    "project_path": None,
    # The session to search on, as its ses- folder name. None: the project's
    # only session
    "session": None,
    # Only use the first num_frames frames of the session. None: every frame
    "num_frames": None,
    # Where the runs are saved
    "output_root": None,
    # Copy the frames used, once per channel, into the runs folder and read
    # them from there. The ScanImage reader reads every frame's header each
    # time it opens a file, which is slow for a large file on a network
    # drive. About 0.5 GB per 1000 frames per channel
    "copy_frames": True,
    # Where the report, tables, figures and chosen config are saved, in a
    # folder per search. None: the project's parameter-search folder
    "results_root": None,
    # The pipeline config the settings left out of the runs come from
    "config_path": str(
        REPOSITORY / "photon_mosaic_pipeline" / "workflow" / "config.yaml"
    ),
    # The reader of the TIFFs, and its arguments. None keeps the config's
    "reader": None,
    "sampling_frequency": None,
    "channel_name": None,
    "motion_channel_name": None,
    # The torch device for suite2p registration and detection, e.g. "cuda"
    "device": None,
    # The image cellpose segments: "max_proj / meanImg", "meanImg" or
    # "max_proj"
    "cellpose_img": "max_proj / meanImg",
    # The cellpose models to try: every diameter run is done with each, and
    # the other cellpose runs with the first. Choosing a model needs a
    # photon-mosaic that supports it (e.g. its add-cpsamv2 branch); check with
    # --check
    "cellpose_models": ["cpsam"],
    # Only run some of the runs: run names per stage, e.g.
    # {"motion": [...], "detection": [...], "traces": [...]}. None: all
    "runs": None,
    # A region to estimate the motion from, [[y0, y1], [x0, x1]], for one
    # more run
    "bounds": None,
    # The classifier probability above which an ROI counts as a cell
    "classifier_threshold": 0.5,
    # The best detection run is the one whose cells other runs also find. Two
    # ROIs are the same cell when they overlap by at least consensus_iou
    # (intersection over union), and a cell is agreed when at least
    # consensus_support of the other runs find it
    "consensus_iou": 0.5,
    "consensus_support": 0.5,
    # The chosen run of each stage, by its name in the report's tables. None:
    # the best frame correlation, the most cells, and the config's trace
    # settings
    "chosen_mc": None,
    "chosen_seg": None,
    "chosen_traces": None,
}

# The config section of each trace step
CONFIG_KEYS = {
    "neuropil": "neuropil",
    "fluorescence": "fluorescence",
    "df_over_f": "dff",
}

# Cell counts at these classifier thresholds go in the detection table too
OTHER_THRESHOLDS = [0.3, 0.7]


def say(message):
    """Print a line of progress at once, for the cluster's log."""
    print(message, flush=True)


# --------------------------------------------------------------------------- #
# Runs
# --------------------------------------------------------------------------- #


def grid(**values):
    """Return every combination of the given setting values, as dicts."""
    keys = list(values)
    return [
        dict(zip(keys, combo)) for combo in itertools.product(*values.values())
    ]


def vary(base, **values):
    """Return base with one setting changed at a time, once per given value."""
    return [
        {**base, key: value}
        for key, options in values.items()
        for value in options
    ]


def unique(runs):
    """Drop repeated settings, keeping the first of each."""
    return list({run_name(settings): settings for settings in runs}.values())


def run_name(settings):
    """A folder name that spells out the settings, e.g.
    nonrigid-True_block_size-64x64.
    """

    def fmt(value):
        if isinstance(value, (list, tuple)):
            return "x".join(fmt(v) for v in value)
        if isinstance(value, dict):
            return "-".join(f"{key}-{fmt(v)}" for key, v in value.items())
        # Folder names can't hold "/", e.g. in cellpose's "max_proj / meanImg"
        return (
            str(value)
            .replace(" / ", "-over-")
            .replace("/", "-")
            .replace(" ", "")
        )

    return (
        "_".join(f"{key}-{fmt(value)}" for key, value in settings.items())
        or "defaults"
    )


def motion_runs(bounds):
    """The motion correction runs: suite2p's, then NoRMCorre's (CaImAn's)."""
    base = {"nonrigid": True, "block_size": [128, 128], "smooth_sigma": 3.0}
    normcorre = {"method": "normcorre", "nonrigid": True}
    return unique(
        [{"nonrigid": False}]
        + grid(
            nonrigid=[True],
            block_size=[[128, 128], [64, 64]],
            smooth_sigma=[1.15, 3.0],
        )
        + vary(
            base,
            max_nonrigid_shift=[10],
            snr_thresh=[1.5],
            do_optimize_motion_params=[True],
            outlier_detrend_window=[10.0],
            clip_negative=[True],
        )
        + [
            {
                **base,
                "do_optimize_motion_params": True,
                "use_ave_image_as_reference": True,
            }
        ]
        # outlier_maxregshift only clips rigid shifts
        + [{"nonrigid": False, "outlier_maxregshift": 0.02}]
        + ([{**base, "bounds": bounds}] if bounds is not None else [])
        + [{"method": "normcorre", "nonrigid": False}, normcorre]
        + vary(
            normcorre,
            strides=[[48, 48]],
            overlaps=[[16, 16]],
            max_shifts=[[12, 12]],
            max_nonrigid_shift=[10],
            niter_rig=[2],
        )
    )


def detection_runs(cellpose_img, cellpose_models=("cpsam",)):
    """The detection runs: suite2p's cellpose, with each model, and
    sparsery.
    """
    other_imgs = [
        img
        for img in ("max_proj / meanImg", "meanImg", "max_proj")
        if img != cellpose_img
    ]
    cellpose = {
        "algorithm": "cellpose",
        "cellpose_model": cellpose_models[0],
        "cellpose_img": cellpose_img,
        "diameter": [16, 16],
    }
    sparsery = {"algorithm": "sparsery", "threshold_scaling": 1.0}
    return unique(
        grid(
            algorithm=["cellpose"],
            cellpose_model=list(cellpose_models),
            cellpose_img=[cellpose_img],
            diameter=[[8, 8], [12, 12], [16, 16], [20, 20], [30, 30]],
        )
        + grid(algorithm=["sparsery"], threshold_scaling=[0.3, 0.5, 1.0, 2.0])
        + vary(
            cellpose,
            tau=[0.3, 0.5, 1.5],
            highpass_time=[50, 300],
            denoise=[True],
            soma_crop=[False],
            cellprob_threshold=[-2.0, -4.0],
            flow_threshold=[0.6, 0.8],
            cellpose_img=other_imgs,
            highpass_spatial=[3.0],
        )
        + vary(
            sparsery,
            tau=[0.3, 0.5, 1.5],
            highpass_time=[50, 300],
            max_overlap=[0.9],
            allow_overlap=[True],
            denoise=[True],
            soma_crop=[False],
            preclassify=[0.5],
            spatial_scale=[1, 2],
        )
    )


def trace_runs():
    """The trace runs: the config's settings, then one change at a time."""
    return unique(
        [{}]
        + vary(
            {},
            neuropil=[
                {"inner_neuropil_radius": 1},
                {"inner_neuropil_radius": 4},
                {"min_neuropil_pixels": 200},
                {"min_neuropil_pixels": 600},
                {"circular": True},
            ],
            fluorescence=[
                {"neuropil_weight": 0.5},
                {"neuropil_weight": 0.9},
                {"method": "regression"},
            ],
            df_over_f=[
                {"method": "maximin"},
                {"win_baseline": 10.0},
                {"win_baseline": 30.0},
                {"prctile_baseline": 10.0},
            ],
        )
        # CaImAn's CNMF background in place of the neuropil ring
        + [
            {
                "background": {"gnb": 1},
                "fluorescence": {
                    "method": "regression",
                    "neuropil_weight": 1.0,
                },
            },
            {
                "background": {"gnb": 1},
                "fluorescence": {
                    "method": "regression",
                    "neuropil_weight": 0.7,
                },
            },
            {
                "background": {"gnb": 2},
                "fluorescence": {
                    "method": "regression",
                    "neuropil_weight": 1.0,
                },
            },
        ]
    )


# --------------------------------------------------------------------------- #
# Scores and figures
# --------------------------------------------------------------------------- #


def sample_chunks(imaging, num_chunks=10, chunk_size=50):
    """Yield chunks of frames, (frames, y, x), spread evenly over every
    epoch of a single-plane imaging.
    """
    epochs = range(imaging.get_num_epochs())
    per_epoch = max(1, num_chunks // len(epochs))
    for epoch in epochs:
        num_frames = imaging.get_num_frames(epoch_index=epoch)
        starts = np.linspace(
            0, max(0, num_frames - chunk_size), per_epoch
        ).astype(int)
        for start in np.unique(starts):
            end = min(start + chunk_size, num_frames)
            yield imaging.get_series(start, end, epoch_index=epoch)[
                ..., 0
            ].astype(np.float32)


def mean_image(imaging):
    """The mean of the sampled frames, on the full frame."""
    total, count = 0.0, 0
    for chunk in sample_chunks(imaging):
        total = total + chunk.sum(axis=0)
        count += len(chunk)
    return total / count


def frame_correlations(imaging, mean, crop):
    """The correlation of each sampled frame with the mean image, in crop."""
    reference = mean[crop].ravel()
    reference = (reference - reference.mean()) / reference.std()
    correlations = []
    for chunk in sample_chunks(imaging):
        frames = chunk[:, crop[0], crop[1]].reshape(len(chunk), -1)
        frames = (frames - frames.mean(axis=1, keepdims=True)) / frames.std(
            axis=1, keepdims=True
        )
        correlations.append(frames @ reference / reference.size)
    return np.concatenate(correlations)


def crispness(image):
    """How sharp an image is: its mean gradient over its mean intensity."""
    gy, gx = np.gradient(image)
    return np.mean(np.hypot(gy, gx)) / np.mean(image)


def cell_probability(rois):
    """Each ROI's probability of being a cell, from suite2p's classifier.
    1 for every ROI if no classifier ran.
    """
    keys = rois.get_property_keys()
    if "iscell_probability" in keys:
        return np.asarray(rois.get_property("iscell_probability"), float)
    if "iscell" in keys:
        return np.asarray(rois.get_property("iscell"), float)
    return np.ones(rois.get_num_rois())


def roi_pixels(rois):
    """Each ROI's pixels, as (ypix, xpix) arrays."""
    masks = sparse.COO(rois.get_roi_image_masks())
    roi_index, ypix, xpix = masks.coords[:3]
    return [
        (ypix[roi_index == i], xpix[roi_index == i])
        for i in range(rois.get_num_rois())
    ]


def roi_overlay(pixels, shape, alpha=0.5, seed=0):
    """RGBA image with each ROI filled in a random colour."""
    rng = np.random.default_rng(seed)
    overlay = np.zeros((*shape, 4))
    for ypix, xpix in pixels:
        overlay[ypix, xpix, :3] = rng.random(3)
        overlay[ypix, xpix, 3] = alpha
    return overlay


def roi_matrix(pixels, shape):
    """ROIs as a sparse (ROIs, pixels) matrix of ones."""
    rows = [np.full(len(ypix), i) for i, (ypix, _) in enumerate(pixels)]
    cols = [ypix * shape[1] + xpix for ypix, xpix in pixels]
    rows = np.concatenate(rows) if rows else np.zeros(0, int)
    cols = np.concatenate(cols) if cols else np.zeros(0, int)
    return scipy.sparse.csr_matrix(
        (np.ones(len(rows), np.float32), (rows, cols)),
        shape=(len(pixels), shape[0] * shape[1]),
    )


def best_overlaps(a, b):
    """For each ROI of a, its highest intersection over union with an ROI
    of b. a and b are roi_matrix outputs.
    """
    best = np.zeros(a.shape[0])
    if a.shape[0] == 0 or b.shape[0] == 0:
        return best
    intersection = (a @ b.T).tocoo()
    size_a, size_b = np.asarray(a.sum(1)).ravel(), np.asarray(b.sum(1)).ravel()
    union = size_a[intersection.row] + size_b[intersection.col]
    iou = intersection.data / (union - intersection.data)
    np.maximum.at(best, intersection.row, iou)
    return best


def consensus(cells, shape, iou, support, iterations=20):
    """Score each detection run by how many of its cells the other runs
    also find.

    Each run's vote is weighted by how well the run itself agrees with the
    others, and the weights are refined until they settle, so runs full of
    noise, which agree with nobody, lose their say.

    Parameters
    ----------
    cells : dict
        Each run's cells, as lists of (ypix, xpix) arrays.
    shape : tuple
        The frame's shape.
    iou : float
        Two ROIs are the same cell when their intersection over union is at
        least this.
    support : float
        A cell is agreed when the other runs that find it hold at least this
        fraction of the other runs' weight.
    iterations : int
        How many times the weights are refined.

    Returns
    -------
    agreed : dict
        Each run's cells: whether each is agreed.
    scores : dict
        Each run's score: the harmonic mean of its agreement (the fraction
        of its cells that are agreed) and its coverage (its number of
        agreed cells over the most any run has), from 0 to 1.
    """
    runs = list(cells)
    matrices = {run: roi_matrix(cells[run], shape) for run in runs}
    # found[run][other]: which of run's cells other also finds
    found = {
        run: {
            other: best_overlaps(matrices[run], matrices[other]) >= iou
            for other in runs
            if other != run and cells[other] and cells[run]
        }
        for run in runs
    }
    weights = {run: 1.0 if cells[run] else 0.0 for run in runs}
    for _ in range(iterations):
        cell_support = {}
        for run in runs:
            total = sum(weights[other] for other in found[run])
            votes = sum(
                weights[other] * hit for other, hit in found[run].items()
            )
            cell_support[run] = (
                votes / total if total else np.zeros(len(cells[run]))
            )
        weights = {
            run: float(np.mean(cell_support[run])) if cells[run] else 0.0
            for run in runs
        }
    agreed = {run: np.asarray(cell_support[run]) >= support for run in runs}
    most = max((hits.sum() for hits in agreed.values()), default=0)
    scores = {}
    for run, hits in agreed.items():
        agreement = hits.mean() if len(hits) else 0.0
        coverage = hits.sum() / most if most else 0.0
        total = agreement + coverage
        scores[run] = 2 * agreement * coverage / total if total else 0.0
    return agreed, scores


def column_correlations(a, b):
    """The correlation of each column of a with the same column of b."""
    a = (a - a.mean(axis=0)) / a.std(axis=0)
    b = (b - b.mean(axis=0)) / b.std(axis=0)
    return (a * b).mean(axis=0)


def show_image(ax, image, title):
    ax.imshow(
        image,
        cmap="gray",
        vmin=np.percentile(image, 1),
        vmax=np.percentile(image, 99),
    )
    ax.set_title(title, fontsize=9)
    ax.axis("off")


def save_figure(figure, path):
    figure.savefig(path, dpi=90, bbox_inches="tight")
    plt.close(figure)


def wrapped(name, width=42):
    """A run name broken over lines, to fit a panel's title."""
    return "\n".join(textwrap.wrap(name, width))


def rank_title(rank, total, name, chosen):
    """A panel title: the run's rank out of all, whether it's chosen, and
    its name.
    """
    mark = "  (chosen)" if name == chosen else ""
    return f"#{rank} of {total}{mark}\n{wrapped(name)}"


def best_and_worst(total, count=5):
    """The ranks of the best runs and of the worst, for comparison: up to
    count of each, the worst never repeating a best.
    """
    best = list(range(1, min(count, total) + 1))
    worst = list(range(max(count, total - count) + 1, total + 1))
    return best, worst


def rank_list(table, chosen, column, label, ranks):
    """Runs of a ranked table, by rank, as a numbered Markdown list."""
    lines = []
    for rank in ranks:
        name = table.index[rank - 1]
        mark = " **(chosen)**" if name == chosen else ""
        value = table.loc[name, column]
        lines.append(f"{rank}. `{name}`: {label} {value:.3g}{mark}")
    return "\n".join(lines)


def ranked_lists(table, chosen, column, label, best, worst):
    """The best runs, and the worst for comparison, as Markdown lists."""
    text = "The best runs:\n\n" + rank_list(table, chosen, column, label, best)
    if worst:
        text += "\n\nThe worst runs, for comparison:\n\n" + rank_list(
            table, chosen, column, label, worst
        )
    return text


# --------------------------------------------------------------------------- #
# The search
# --------------------------------------------------------------------------- #


class Search:
    """One parameter search: its inputs, its session, and its runs."""

    def __init__(self, inputs_path):
        self.inputs_path = Path(inputs_path)
        self.inputs = self._read_inputs()
        self._prepare_config()
        self._find_session()
        self.run_root = (
            Path(self.inputs["output_root"]) / self.subject / self.session
        )
        self.today = time.strftime("%Y-%m-%d")
        self.search_name = f"{self.subject}_{self.session}_{self.today}"
        results_root = self.inputs["results_root"]
        if results_root is None:
            # Next to rawdata/ and derivatives/; NeuroBlueprint accepts it
            results_root = self.project_path / "parameter-search"
        self.search_folder = Path(results_root) / self.search_name
        self.figures_folder = self.search_folder / "figures"
        self.figures_folder.mkdir(parents=True, exist_ok=True)
        self._imagings = {}

    # ---- Inputs, config and session

    def _read_inputs(self):
        given = yaml.safe_load(self.inputs_path.read_text()) or {}
        unknown = sorted(set(given) - set(DEFAULT_INPUTS))
        if unknown:
            raise ValueError(
                f"Unknown inputs in {self.inputs_path}: {unknown}"
            )
        inputs = {
            **DEFAULT_INPUTS,
            **{
                key: value for key, value in given.items() if value is not None
            },
        }
        for required in ("project_path", "output_root"):
            if inputs[required] is None:
                raise ValueError(f"Set {required} in {self.inputs_path}")
        return inputs

    def _prepare_config(self):
        inputs = self.inputs
        self.config_path = Path(inputs["config_path"])
        self.config = yaml.safe_load(self.config_path.read_text())
        self.mc_config = self.config["motion_correction"]
        self.seg_config = self.config["segmentation"]
        if inputs["reader"] is not None:
            self.mc_config["reader"] = inputs["reader"]
        reader_kwargs = dict(self.mc_config.get("reader_kwargs") or {})
        if self.mc_config["reader"] != "read_tiff_imaging":
            # Only a plain TIFF needs its rate given
            reader_kwargs.pop("sampling_frequency", None)
        elif inputs["sampling_frequency"] is not None:
            reader_kwargs["sampling_frequency"] = inputs["sampling_frequency"]
        if inputs["channel_name"] is not None:
            reader_kwargs["channel_name"] = inputs["channel_name"]
        self.mc_config["reader_kwargs"] = reader_kwargs
        if inputs["motion_channel_name"] is not None:
            self.mc_config["motion_channel_name"] = inputs[
                "motion_channel_name"
            ]
        # Detection takes the frame rate from the movie, and rejects an fs
        # setting
        self.seg_config["settings"].pop("fs", None)
        if inputs["device"] is not None:
            self.mc_config["settings"]["device"] = inputs["device"]
            self.seg_config["settings"]["device"] = inputs["device"]

    def _find_session(self):
        """Find the session's TIFFs as photon-mosaic-pipeline finds them. The
        pipeline also checks the project's folder names, and refuses to run if
        NeuroBlueprint rejects them: the search warns and carries on.
        """
        self.project_path = Path(self.inputs["project_path"]).resolve()
        discovery = self.config["dataset_discovery"]
        self.project_problem = None
        try:
            tiffs = find_raw_data_paths(self.project_path, **discovery)
        except Exception as error:
            self.project_problem = str(error).splitlines()[0]
            say(
                "WARNING: photon-mosaic-pipeline would refuse this project: "
                f"{self.project_problem}"
            )
            say(
                "The search carries on; rename the folders before running "
                "the pipeline on it."
            )
            tiffs = sorted(
                {
                    tiff
                    for pattern in discovery.get("tiff_patterns", ["*.tif"])
                    for tiff in self.project_path.rglob(
                        f"rawdata/sub-*/ses-*/funcimg/{pattern}"
                    )
                }
            )
        recordings = sorted(
            {(p.parents[2].name, p.parents[1].name) for p in tiffs}
        )
        matching = [
            r for r in recordings if self.inputs["session"] in (None, r[1])
        ]
        if len(matching) != 1:
            raise ValueError(
                f"Set session to one of: {[ses for _, ses in recordings]}"
            )
        self.subject, self.session = matching[0]
        self.tiff_paths = [
            str(p)
            for p in tiffs
            if (p.parents[2].name, p.parents[1].name) == matching[0]
        ]
        self.num_frames = self.inputs["num_frames"]

    @property
    def imaging(self):
        """The session's frames, on the channel that is processed."""
        return self.channel_imaging(self.inputs["channel_name"])

    def channel_imaging(self, channel_name):
        """The session's first num_frames frames of one channel (None: the
        reader's own channel), opened once. With copy_frames, they're copied
        into the runs folder the first time and read from the copy after.
        """
        if channel_name in self._imagings:
            return self._imagings[channel_name]
        reader_kwargs = dict(self.mc_config.get("reader_kwargs") or {})
        if channel_name is not None:
            reader_kwargs["channel_name"] = channel_name

        def read():
            return read_session(
                self.tiff_paths,
                self.mc_config["reader"],
                reader_kwargs,
                self.num_frames,
            )

        if not self.inputs["copy_frames"]:
            imaging = read()
        else:
            label = channel_name or "frames"
            folder = self.run_root / "frames" / run_name({"channel": label})
            say(f"Copying the frames of {label}")
            self.run_once(
                folder,
                lambda: read().save(
                    format="binary", folder=folder, overwrite=True
                ),
                {"channel": label},
            )
            imaging = load(folder)
        self._imagings[channel_name] = imaging
        return imaging

    # ---- Runs, reused when they're done

    @staticmethod
    def done_file(folder):
        """The JSON next to a run's folder that marks the run as finished."""
        return folder.parent / f"{folder.name}.json"

    def run_once(self, folder, run, settings):
        """Call run() unless a previous call on folder finished from the same
        TIFFs and frames, and return the seconds it took.
        """
        marker = self.done_file(folder)
        tiffs = [str(Path(path).resolve()) for path in self.tiff_paths]
        if marker.exists():
            done = json.loads(marker.read_text())
            if (
                done.get("tiffs") == tiffs
                and done.get("num_frames") == self.num_frames
            ):
                say("  done before, reused")
                return done["seconds"]
        folder.parent.mkdir(parents=True, exist_ok=True)
        start = time.time()
        run()
        seconds = time.time() - start
        marker.write_text(
            json.dumps(
                {
                    "settings": settings,
                    "tiffs": tiffs,
                    "num_frames": self.num_frames,
                    "seconds": seconds,
                }
            )
        )
        say(f"  {seconds / 60:.1f} min")
        return seconds

    def chosen(self, stage, names, automatic):
        """The chosen run of a stage: the inputs', or else the automatic
        pick.
        """
        name = self.inputs[f"chosen_{stage}"]
        if name is not None and name not in names:
            raise ValueError(
                f"chosen_{stage} isn't a run of this search: {name}"
            )
        return name or automatic

    # ---- The runs of each stage

    def run_list(self, stage):
        """The settings of a stage's runs ("motion", "detection" or "traces"),
        keeping only those the runs input names for it, if it names any.
        """
        if stage == "motion":
            runs = motion_runs(self.inputs["bounds"])
        elif stage == "detection":
            runs = detection_runs(
                self.inputs["cellpose_img"], self.inputs["cellpose_models"]
            )
        else:
            runs = trace_runs()
        keep = (self.inputs["runs"] or {}).get(stage)
        if keep:
            unknown = sorted(set(keep) - {run_name(s) for s in runs})
            if unknown:
                raise ValueError(f"Unknown {stage} runs in runs: {unknown}")
            # The config's trace settings always run: the others are
            # compared with them
            runs = [
                s
                for s in runs
                if run_name(s) in keep or (stage == "traces" and not s)
            ]
        return runs

    def settings_of(self, stage, name):
        """The settings of one run of a stage, by its name."""
        for settings in self.run_list(stage):
            if run_name(settings) == name:
                return settings
        raise ValueError(f"{name} isn't a {stage} run of this search")

    # ---- Stage 1: motion correction

    def mc_method_and_settings(self, settings):
        """The method a run uses and the settings it passes on. A run of the
        config's method starts from the config's settings; a run of another
        method starts from that method's defaults.
        """
        method = settings.get("method", self.mc_config["method"])
        own = {
            key: value for key, value in settings.items() if key != "method"
        }
        base = (
            self.mc_config["settings"]
            if method == self.mc_config["method"]
            else {}
        )
        return method, {**base, **own}

    def motion_folder(self, name):
        return self.run_root / "motion_correction" / name

    def movie_folder(self, name):
        """Where a motion correction run's registered movie is written."""
        return self.motion_folder(name) / "movie"

    def motion_run(self, name):
        """Estimate one run's motion and save it; no movie is written."""
        settings = self.settings_of("motion", name)
        folder = self.motion_folder(name)
        method, method_settings = self.mc_method_and_settings(settings)
        say(f"Motion correction: {name}")

        def run():
            # As the pipeline's estimate_motion does, on the frames read
            # once: the motion of the motion channel
            reference = self.channel_imaging(
                self.mc_config.get("motion_channel_name")
                or self.inputs["channel_name"]
            )
            motion = compute_motion(
                imaging=reference, method=method, settings=method_settings
            )
            folder.mkdir(parents=True, exist_ok=True)
            with open(folder / "motion.pkl", "wb") as file:
                pickle.dump(motion.to_dict(), file)

        return self.run_once(folder, run, settings)

    def registered(self, name):
        """One run's registered movie, applied as frames are read, and its
        motion.
        """
        method, _ = self.mc_method_and_settings(
            self.settings_of("motion", name)
        )
        with open(self.motion_folder(name) / "motion.pkl", "rb") as file:
            motion = Motion.from_dict(pickle.load(file), imaging=self.imaging)
        registered = register_motion(
            imaging=self.imaging, motion=motion, method=method
        )
        return registered, motion

    def write_movie(self, name):
        """Write one run's registered movie, which detection reads, and
        delete the other runs' movies, which can be written again from their
        saved motion.
        """
        movie = self.movie_folder(name)
        say(f"Writing the registered movie of {name}")
        registered, _ = self.registered(name)
        self.run_once(
            movie,
            lambda: registered.save(
                format="binary", folder=movie, overwrite=True
            ),
            self.settings_of("motion", name),
        )
        for other in (self.run_root / "motion_correction").glob("*/movie"):
            if other != movie:
                shutil.rmtree(other)
                self.done_file(other).unlink(missing_ok=True)
        return movie

    @staticmethod
    def _score_cache(folder):
        """A run's saved scores, unless its motion has changed since."""
        path = folder / "scores.pkl"
        motion = folder / "motion.pkl"
        if not path.exists() or path.stat().st_mtime < motion.stat().st_mtime:
            return None
        with open(path, "rb") as file:
            return pickle.load(file)

    def motion_correction(self, save_movie=True):
        """Run every motion correction run not done yet, score them all,
        choose one, and draw the figures. With save_movie, also write the
        chosen run's registered movie.
        """
        say("== Stage 1: motion correction")
        runs = {}
        for settings in self.run_list("motion"):
            name = run_name(settings)
            seconds = self.motion_run(name)
            runs[name] = {
                "folder": self.motion_folder(name),
                "settings": settings,
                "seconds": seconds,
            }

        # One run at a time, keeping only its mean image, valid region and
        # correlations: a run's motion and registered view can take many GB
        say("Scoring the registered movies")
        for name, run in runs.items():
            run["cache"] = self._score_cache(run["folder"]) or {}
            if {"mean", "yrange", "xrange"} <= run["cache"].keys():
                for key in ("mean", "yrange", "xrange"):
                    run[key] = run["cache"][key]
                continue
            # Registered as frames are read, so no movie is written
            registered, motion = self.registered(name)
            run["mean"] = mean_image(registered)
            shape = run["mean"].shape
            run["yrange"] = _common_range(motion.yranges) or [0, shape[0]]
            run["xrange"] = _common_range(motion.xranges) or [0, shape[1]]
            del registered, motion
            gc.collect()
        # The region in view in every run
        y0, y1 = (
            max(r["yrange"][0] for r in runs.values()),
            min(r["yrange"][1] for r in runs.values()),
        )
        x0, x1 = (
            max(r["xrange"][0] for r in runs.values()),
            min(r["xrange"][1] for r in runs.values()),
        )
        crop = (slice(y0, y1), slice(x0, x1))
        rows = []
        for name, run in runs.items():
            # Reused while the region in view is the same
            if run["cache"].get("crop") == (y0, y1, x0, x1):
                run["correlations"] = run["cache"]["correlations"]
            else:
                registered, _ = self.registered(name)
                run["correlations"] = frame_correlations(
                    registered, run["mean"], crop
                )
                del registered
                gc.collect()
            with open(run["folder"] / "scores.pkl", "wb") as file:
                pickle.dump(
                    {
                        "mean": run["mean"],
                        "yrange": run["yrange"],
                        "xrange": run["xrange"],
                        "crop": (y0, y1, x0, x1),
                        "correlations": run["correlations"],
                    },
                    file,
                )
            rows.append(
                {
                    "run": name,
                    "frame_correlation": run["correlations"].mean(),
                    "worst_frame_correlation": np.percentile(
                        run["correlations"], 1
                    ),
                    "crispness": crispness(run["mean"][crop]),
                    "minutes": run["seconds"] / 60,
                }
            )
        self.mc_runs = runs
        self.mc_table = (
            pd.DataFrame(rows)
            .set_index("run")
            .sort_values("frame_correlation", ascending=False)
        )
        self.mc_table.insert(0, "rank", range(1, len(self.mc_table) + 1))
        self.best_mc = self.chosen("mc", runs, self.mc_table.index[0])
        self.best_movie = self.movie_folder(self.best_mc)
        say(f"Chosen: {self.best_mc}")

        # Mean images, full frame and a zoom on the centre, where blur from
        # motion is easiest to see
        n = len(runs)
        figure, axes = plt.subplots(2, n, figsize=(4 * n, 8), squeeze=False)
        cy, cx = (y0 + y1) // 2, (x0 + x1) // 2
        half = min(y1 - y0, x1 - x0) // 6
        for i, name in enumerate(self.mc_table.index):
            mean = runs[name]["mean"]
            show_image(
                axes[0, i], mean, rank_title(i + 1, n, name, self.best_mc)
            )
            show_image(
                axes[1, i],
                mean[cy - half : cy + half, cx - half : cx + half],
                "centre zoom",
            )
        figure.tight_layout()
        save_figure(figure, self.figures_folder / "mean_images.png")

        # The 5 best runs, in order, and the 5 worst below them, for
        # comparison, with their frame correlation
        best, worst = best_and_worst(n)
        blocks = [best] + ([worst] if worst else [])
        n_cols = len(best)
        # Constrained layout leaves room for each panel's title
        figure, axes = plt.subplots(
            2 * len(blocks),
            n_cols,
            figsize=(5 * n_cols, 10.5 * len(blocks)),
            squeeze=False,
            layout="constrained",
        )
        for block, ranks in enumerate(blocks):
            for i in range(n_cols):
                full, zoom = axes[2 * block, i], axes[2 * block + 1, i]
                if i >= len(ranks):
                    full.axis("off")
                    zoom.axis("off")
                    continue
                name = self.mc_table.index[ranks[i] - 1]
                mean = runs[name]["mean"]
                score = self.mc_table.loc[name, "frame_correlation"]
                show_image(
                    full,
                    mean,
                    f"{rank_title(ranks[i], n, name, self.best_mc)}\n"
                    f"frame correlation {score:.3f}",
                )
                show_image(
                    zoom,
                    mean[cy - half : cy + half, cx - half : cx + half],
                    "centre zoom",
                )
        title = "The best motion correction runs"
        if worst:
            title += " (top) and the worst (bottom)"
        figure.suptitle(title, fontsize=14)
        save_figure(figure, self.figures_folder / "best_motion_correction.png")

        # Correlation of each sampled frame: dips mark frames that stayed
        # misaligned
        figure, ax = plt.subplots(figsize=(12, 3))
        # One colour per run: the default cycle repeats after 10
        colours = plt.cm.tab20(np.linspace(0, 1, max(len(runs), 2)))
        for rank, (colour, name) in enumerate(
            zip(colours, self.mc_table.index), start=1
        ):
            ax.plot(
                runs[name]["correlations"],
                label=f"#{rank} {name}",
                lw=0.8,
                color=colour,
            )
        ax.set_xlabel("sampled frame")
        ax.set_ylabel("correlation with mean")
        # Outside the axes, to the right, so it covers none of the curves
        ax.legend(
            fontsize=6,
            loc="upper left",
            bbox_to_anchor=(1.01, 1),
            borderaxespad=0,
            frameon=False,
        )
        save_figure(figure, self.figures_folder / "frame_correlation.png")

        if save_movie:
            self.write_movie(self.best_mc)

    # ---- Stage 2: cell detection

    def seg_folder(self, mc, name):
        return self.run_root / "segmentation" / mc / name

    def detection_run(self, mc, name):
        """Run one detection run on the registered movie of motion
        correction run mc.
        """
        settings = self.settings_of("detection", name)
        folder = self.seg_folder(mc, name)
        say(f"Detection: {name}")
        return self.run_once(
            folder,
            lambda: detect_rois(
                self.movie_folder(mc),
                folder,
                method=self.seg_config["method"],
                settings={**self.seg_config["settings"], **settings},
            ),
            settings,
        )

    def detection(self):
        """Run every detection run not done yet on the chosen registered
        movie, compare their cells, choose one, and draw the figures.
        """
        say("== Stage 2: cell detection")
        try:
            import cellpose  # noqa: F401
        except ImportError:
            say(
                "WARNING: cellpose isn't installed: the cellpose runs will "
                "run sparsery instead"
            )

        threshold = self.inputs["classifier_threshold"]
        folders, settings_of, rows, results = {}, {}, [], {}
        for settings in self.run_list("detection"):
            name = run_name(settings)
            folder = self.seg_folder(self.best_mc, name)
            seconds = self.detection_run(self.best_mc, name)
            rois = load(folder / "rois")
            pixels, probability = roi_pixels(rois), cell_probability(rois)
            is_cell = probability >= threshold
            sizes = np.array([len(ypix) for ypix, _ in pixels])
            folders[name], settings_of[name], results[name] = (
                folder,
                settings,
                (pixels, is_cell),
            )
            rows.append(
                {
                    "run": name,
                    "rois": len(pixels),
                    "cells": int(is_cell.sum()),
                    **{
                        f"cells_p{t}": int((probability >= t).sum())
                        for t in OTHER_THRESHOLDS
                    },
                    "median_pixels": float(np.median(sizes[is_cell]))
                    if is_cell.any()
                    else np.nan,
                    "minutes": seconds / 60,
                }
            )
        self.seg_folders, self.seg_run_settings = folders, settings_of
        table = pd.DataFrame(rows).set_index("run")

        # Real cells are found by many runs; noise is found by few
        say("Comparing the runs' cells")
        mean = self.mc_runs[self.best_mc]["mean"]
        cells = {
            name: [p for p, keep in zip(pixels, is_cell) if keep]
            for name, (pixels, is_cell) in results.items()
        }
        agreed, scores = consensus(
            cells,
            mean.shape,
            self.inputs["consensus_iou"],
            self.inputs["consensus_support"],
        )
        table.insert(2, "agreed", [int(agreed[n].sum()) for n in table.index])
        table.insert(
            3,
            "agreement",
            [
                agreed[n].mean() if len(agreed[n]) else np.nan
                for n in table.index
            ],
        )
        table.insert(4, "consensus", [scores[n] for n in table.index])
        table = table.sort_values(["consensus", "agreed"], ascending=False)
        table.insert(0, "rank", range(1, len(table) + 1))
        self.seg_table = table
        self.best_seg = self.chosen("seg", folders, table.index[0])
        say(f"Chosen: {self.best_seg}")

        red = np.array([1.0, 0.0, 0.0, 0.6])

        total = len(self.seg_table)

        def draw(ax, rank, name):
            pixels, is_cell = results[name]
            found = agreed[name]
            show_image(
                ax,
                mean,
                f"{rank_title(rank, total, name, self.best_seg)}\n"
                f"{found.sum()} agreed / {is_cell.sum()} cells / "
                f"{len(pixels)} ROIs, consensus {scores[name]:.2f}",
            )
            # Agreed cells in colour, cells no other run agrees on in red
            overlay = roi_overlay(
                [p for p, keep in zip(cells[name], found) if keep], mean.shape
            )
            for (ypix, xpix), keep in zip(cells[name], found):
                if not keep:
                    overlay[ypix, xpix] = red
            ax.imshow(overlay)

        def draw_runs(ranks, n_cols, size, path, title=None):
            """Draw the runs of these ranks; None leaves a panel empty."""
            n_rows = math.ceil(len(ranks) / n_cols)
            # Constrained layout leaves room for each panel's title
            figure, axes = plt.subplots(
                n_rows,
                n_cols,
                figsize=(size * n_cols, (size + 1) * n_rows + 0.5),
                squeeze=False,
                layout="constrained",
            )
            for ax, rank in zip(axes.flat, ranks):
                if rank is not None:
                    draw(ax, rank, self.seg_table.index[rank - 1])
            for ax in axes.flat:
                ax.axis("off")
            if title:
                figure.suptitle(title, fontsize=14)
            save_figure(figure, path)

        draw_runs(
            list(range(1, total + 1)),
            min(3, total),
            6,
            self.figures_folder / "rois.png",
        )
        # The 5 best runs in a row, and the 5 worst below, for comparison
        best, worst = best_and_worst(total)
        title = "The best detection runs, by consensus"
        ranks = list(best)
        if worst:
            title += " (top), and the worst (bottom)"
            # The worst start a new row; empty panels fill the rest
            ranks += worst + [None] * (len(best) - len(worst))
        draw_runs(
            ranks,
            len(best),
            6,
            self.figures_folder / "best_detection.png",
            title,
        )

    # ---- Stage 3: neuropil, fluorescence and dF/F

    def step_params(self, settings, step):
        """The config's parameters of a step, with the run's changes on top."""
        return {
            **(self.config.get(CONFIG_KEYS[step]) or {}),
            **settings.get(step, {}),
        }

    def trace_folder(self, mc, seg, name):
        return self.run_root / "traces" / mc / seg / name

    def trace_run(self, mc, seg, name):
        """Extract one trace run's traces from the ROIs of detection run seg,
        on the registered movie of motion correction run mc.
        """
        settings = self.settings_of("traces", name)
        folder = self.trace_folder(mc, seg, name)
        say(f"Traces: {name}")
        return self.run_once(
            folder,
            lambda: self._run_traces(
                folder,
                settings,
                self.movie_folder(mc),
                self.seg_folder(mc, seg),
            ),
            settings,
        )

    def _run_traces(self, folder, settings, movie, seg_folder):
        if "background" in settings:
            # The pipeline's neuropil rule only makes the ring, so a CNMF
            # background is fitted here
            analyzer = create_roi_analyzer(
                load(seg_folder / "rois"),
                load(movie),
                format="binary_folder",
                folder=folder,
                overwrite=True,
            )
            analyzer.compute("background", **settings["background"])
        else:
            create_analyzer_with_neuropil(
                movie,
                seg_folder,
                folder,
                self.step_params(settings, "neuropil"),
            )
        compute_extension(
            folder, "fluorescence", self.step_params(settings, "fluorescence")
        )
        compute_extension(
            folder, "df_over_f", self.step_params(settings, "df_over_f")
        )

    def traces(self):
        """Run every trace run not done yet on the chosen ROIs, score them,
        choose one, and draw the figure.
        """
        say("== Stage 3: neuropil, fluorescence and dF/F")
        self.trace_table, self.best_traces, self.trace_run_settings = (
            None,
            None,
            {},
        )
        if load(self.seg_folders[self.best_seg] / "rois").get_num_rois() == 0:
            say(
                f"WARNING: {self.best_seg} found no ROIs, so there are no "
                "traces to extract. Set chosen_seg to a run that found cells "
                "and run the search again."
            )
            return
        threshold = self.inputs["classifier_threshold"]
        folders, settings_of, rows, results = {}, {}, [], {}
        for settings in self.run_list("traces"):
            name = run_name(settings)
            folder = self.trace_folder(self.best_mc, self.best_seg, name)
            seconds = self.trace_run(self.best_mc, self.best_seg, name)
            analyzer = load(folder)
            fluorescence = analyzer.get_extension("fluorescence")
            df_over_f = analyzer.get_extension("df_over_f")
            is_cell = cell_probability(analyzer.rois) >= threshold
            F = fluorescence.get_data()[:, is_cell]
            neuropil = fluorescence.get_data(key="background")
            dff = df_over_f.get_data()[:, is_cell]
            f0 = df_over_f.data["f0"][:, is_cell]
            fs = analyzer.sampling_frequency
            pairwise = (
                np.corrcoef(dff.T)
                if dff.shape[1] > 1
                else np.full((1, 1), np.nan)
            )
            folders[name], settings_of[name], results[name] = (
                folder,
                settings,
                {"dff": dff, "fs": fs},
            )
            rows.append(
                {
                    "run": name,
                    "skew": np.nanmedian(skew(dff, axis=0)),
                    "noise_level": np.nanmedian(
                        np.median(np.abs(np.diff(dff, axis=0)), axis=0)
                        / np.sqrt(fs)
                        * 100
                    ),
                    "neuropil_correlation": (
                        np.nanmedian(
                            column_correlations(F, neuropil[:, is_cell])
                        )
                        if neuropil.shape[1]
                        else np.nan
                    ),
                    "pairwise_correlation": np.nanmean(
                        pairwise[np.triu_indices_from(pairwise, k=1)]
                    ),
                    "bad_baseline": float((f0.min(axis=0) <= 0).mean())
                    if f0.shape[1]
                    else np.nan,
                    "minutes": seconds / 60,
                }
            )
        self.trace_folders, self.trace_run_settings, self.trace_results = (
            folders,
            settings_of,
            results,
        )
        self.trace_table = pd.DataFrame(rows).set_index("run")
        self.best_traces = self.chosen("traces", folders, run_name({}))
        say(f"Chosen: {self.best_traces}")

        # A few cells with clear transients in the config's run, the same
        # ones in every run
        reference = results[run_name({})]["dff"]
        examples = np.argsort(skew(reference, axis=0))[::-1][:4]
        spacing = (
            np.nanpercentile(reference[:, examples], 99)
            if len(examples)
            else 1
        )
        figure, axes = plt.subplots(
            len(results),
            1,
            figsize=(12, 1.6 * len(results)),
            sharex=True,
            squeeze=False,
        )
        for ax, (name, result) in zip(axes[:, 0], results.items()):
            time_s = np.arange(len(result["dff"])) / result["fs"]
            for k, roi in enumerate(examples):
                ax.plot(time_s, result["dff"][:, roi] + k * spacing, lw=0.7)
            ax.set_title(name, fontsize=8, loc="left")
            ax.set_yticks([])
        axes[-1, 0].set_xlabel("time (s)")
        figure.tight_layout()
        save_figure(figure, self.figures_folder / "example_traces.png")

    # ---- Results

    def chosen_config(self):
        """The config sections of the chosen runs, on top of the config."""
        method, mc_settings = self.mc_method_and_settings(
            self.mc_runs[self.best_mc]["settings"]
        )
        config = {
            "motion_correction": {
                **self.mc_config,
                "method": method,
                "settings": mc_settings,
            },
            "segmentation": {
                **self.seg_config,
                "settings": {
                    **self.seg_config["settings"],
                    **self.seg_run_settings[self.best_seg],
                },
            },
        }
        trace_settings = self.trace_run_settings.get(self.best_traces, {})
        for step, key in CONFIG_KEYS.items():
            config[key] = self.step_params(trace_settings, step)
        # Through JSON so tuples are written as plain YAML lists
        return json.loads(json.dumps(config, default=float))

    def save_results(self):
        folder = self.search_folder
        chosen = self.chosen_config()
        original = yaml.safe_load(self.config_path.read_text())
        pipeline_config = {
            **original,
            **chosen,
            "project_path": str(self.project_path),
        }
        config_path = folder / "config.yaml"
        config_path.write_text(
            "# photon-mosaic-pipeline config chosen by "
            f"parameter_search/search.py on {self.today}.\n"
            "# README.md, next to this file, says how each setting was "
            "chosen.\n" + yaml.safe_dump(pipeline_config, sort_keys=False)
        )
        shutil.copyfile(self.inputs_path, folder / "inputs.yaml")
        self.mc_table.to_csv(folder / "motion_correction.csv")
        self.seg_table.to_csv(folder / "detection.csv")
        if self.trace_table is not None:
            self.trace_table.to_csv(folder / "traces.csv")

        changes = []
        for section, settings in chosen.items():
            changes += changed_settings(
                original.get(section) or {}, settings, f"{section}."
            )
        (folder / "README.md").write_text(self.report(config_path, changes))
        say(f"Saved in {folder}")
        say(
            "To run the pipeline with these settings:\n"
            f"  photon-mosaic-pipeline --config {config_path}"
        )

    def report(self, config_path, changes):
        num_frames, fs = (
            self.imaging.get_total_frames(),
            self.imaging.sampling_frequency,
        )
        duration = num_frames / fs
        trace_settings = self.trace_run_settings.get(self.best_traces, {})
        win_baseline = self.step_params(trace_settings, "df_over_f").get(
            "win_baseline", 60.0
        )

        caveats = [
            f"The search ran on {num_frames} frames ({duration:.0f} s) of "
            "one recording. Confirm the chosen settings on a longer "
            "recording, and on another session, before using them for "
            "every session.",
            "No score here is ground truth. Each table is a set of "
            "proxies, so the figures matter as much "
            "as the numbers.",
        ]
        if self.project_problem:
            caveats.append(
                "photon-mosaic-pipeline would refuse to run on this project "
                "as it is, because NeuroBlueprint rejects its folder names: "
                f"{self.project_problem}. Rename them first."
            )
        if win_baseline > duration:
            caveats.append(
                f"The ΔF/F baseline window ({win_baseline:g} s) is longer "
                "than the test recording, so each ROI's baseline is a "
                "single value and the ΔF/F settings are only roughly tested."
            )
        if self.trace_table is None:
            caveats.append(
                f"The chosen detection run, {self.best_seg}, found no ROIs, "
                "so step 3 didn't run and config.yaml keeps the config's "
                "trace settings. Set chosen_seg to a run that found cells "
                "and run the search again."
            )
        if "background" in trace_settings:
            caveats.append(
                "The chosen traces use CaImAn's CNMF background, which the "
                "pipeline can't run yet. Until it can, the pipeline uses the "
                "neuropil ring in config.yaml's neuropil section instead."
            )
        if changes:
            changes_text = (
                f"Changes from `{self.config_path}`:\n\n"
                + markdown_table(
                    ["setting", "was", "now"],
                    [
                        [f"`{name}`", f"`{a}`", f"`{b}`"]
                        for name, a, b in changes
                    ],
                )
            )
        else:
            changes_text = (
                f"No changes: `{self.config_path}` already had the chosen "
                "settings."
            )
        tiffs = "\n".join(f"- `{path}`" for path in self.tiff_paths)
        first_word = "the first " if self.num_frames else ""
        versions = (
            version("photon-mosaic"),
            version("photon-mosaic-pipeline"),
        )
        threshold = self.inputs["classifier_threshold"]
        support = self.inputs["consensus_support"]
        overlap = self.inputs["consensus_iou"]
        mc_best, mc_worst = best_and_worst(len(self.mc_table))
        seg_best, seg_worst = best_and_worst(len(self.seg_table))
        mc_lists = ranked_lists(
            self.mc_table,
            self.best_mc,
            "frame_correlation",
            "frame correlation",
            mc_best,
            mc_worst,
        )
        seg_lists = ranked_lists(
            self.seg_table,
            self.best_seg,
            "consensus",
            "consensus",
            seg_best,
            seg_worst,
        )

        return f"""# Parameter search: {self.search_name}

Run on {self.today} with photon-mosaic {versions[0]} and
photon-mosaic-pipeline {versions[1]}, on {first_word}{num_frames} frames of
{len(self.tiff_paths)} TIFF(s), at {fs:.3f} Hz
({duration:.0f} s):

{tiffs}

The inputs of this search are in `inputs.yaml`.

## Use these settings

`config.yaml`, in this folder, is the pipeline's config with the chosen
settings. To process the project with it:

```
photon-mosaic-pipeline --config {config_path}
```

{changes_text}

## How the search works

Three steps of the pipeline are tuned in order, each on the chosen result of
the one before: motion correction, cell detection, then neuropil correction,
fluorescence and ΔF/F. Within a step, each run changes one setting from a
baseline, so each run shows the effect of one change. Every run uses the
pipeline's own code, so the chosen settings behave the same in the pipeline.
There's no ground truth for this recording, so each step is judged on several
scores and on the figures. To choose other runs, set `chosen_mc`, `chosen_seg`
and `chosen_traces` in the inputs and run the search again: finished runs are
reused.

## 1. Motion correction

Chosen: `{self.best_mc}`.

Ranked by frame correlation:

{mc_lists}

![The best and the worst runs](figures/best_motion_correction.png)

- **frame_correlation**: the mean correlation of each frame with the mean
  image, on the area every run kept in view. Higher means the frames line up
  better.
- **worst_frame_correlation**: the 1st percentile of the same, for frames that
  stayed misaligned.
- **crispness**: how sharp the mean image is. Non-rigid registration slightly
  smooths each frame, which lowers it, so only compare it between runs of the
  same kind.

{results_table(self.mc_table, self.best_mc)}

![Mean images: full frame and a zoom on the centre](figures/mean_images.png)

![Each frame's correlation with the mean](figures/frame_correlation.png)

## 2. Cell detection

Chosen: `{self.best_seg}`, on the movie chosen in step 1.

Ranked by consensus (see below):

{seg_lists}

![The best and the worst runs](figures/best_detection.png)

An ROI counts as a cell when suite2p's classifier gives it a probability of
at least {threshold}. The `cells_p` columns give the count at other
thresholds.

More cells isn't better when the extra ones are noise, so the runs are
compared with each other: a real cell is found by many runs, noise by few.
Two ROIs are the same cell when they overlap by at least {overlap:.0%}
(intersection over union). Each run's vote is weighted by how well that run
agrees with the others, so runs full of noise lose their say, and a cell is
**agreed** when the runs that find it hold at least {support:.0%} of the other
runs' weight.

- **agreed**: the run's number of agreed cells.
- **agreement**: the fraction of the run's cells that are agreed. Noise
  lowers it.
- **consensus**: the harmonic mean of the agreement and the run's agreed
  cells over the most any run has, from 0 to 1. It's highest for a run that
  finds many cells and few that no other run finds. The run with the highest
  consensus is chosen unless `chosen_seg` is set.

In the figure, agreed cells are in colour and the cells no other run agrees
on are in red.

{results_table(self.seg_table, self.best_seg)}

![ROIs counted as cells, on the mean image](figures/rois.png)

{self.traces_section()}
## Caveats

{chr(10).join(f"- {caveat}" for caveat in caveats)}

## Files

- `config.yaml`: the pipeline's config with the chosen settings.
- `inputs.yaml`: the inputs of this search.
- `motion_correction.csv`, `detection.csv`, `traces.csv`: the tables above,
  unrounded.
- `figures/`: the figures above. `best_motion_correction.png` and
  `best_detection.png` show the 5 best runs of each step and, below them, the
  5 worst, for comparison; the other figures show every run. Every run is
  numbered by its rank.
- The runs themselves are in `{self.run_root.resolve()}`: each motion
  correction run's motion, the chosen run's registered movie, and the ROIs and
  traces.
"""

    def traces_section(self):
        """The report's section on step 3, or a note that it didn't run."""
        if self.trace_table is None:
            return (
                "## 3. Traces\n\nNot run: the chosen detection run found no "
                "ROIs (see the caveats).\n"
            )
        return f"""## 3. Traces

Chosen: `{self.best_traces}`, on the ROIs chosen in step 2. The scores are
computed on the ROIs counted as cells.

- **skew**: the median skewness of the ΔF/F traces. Clearer calcium transients
  give a higher skew.
- **noise_level**: the median frame-to-frame change of ΔF/F, in CASCADE's
  standardised units. Lower is cleaner.
- **neuropil_correlation**: the median correlation of each corrected trace
  with its neuropil estimate. Well above 0 means neuropil is left in the
  trace; below 0 means too much was subtracted.
- **pairwise_correlation**: the mean correlation between different cells'
  ΔF/F. Leftover neuropil, shared between cells, raises it.
- **bad_baseline**: the fraction of cells whose baseline drops to 0 or below,
  where ΔF/F is meaningless.

These scores pull against each other: removing more neuropil lowers both
correlations but breaks more baselines.

{results_table(self.trace_table, self.best_traces)}

![The same example cells in every run](figures/example_traces.png)
"""

    def check(self):
        """Check every run's settings, and the config's, against the
        installed photon-mosaic, without running anything. Return the
        problems found.
        """
        problems = check_config(self.config)
        motion_classes, segmentation, unsupported, extensions = (
            _settings_classes()
        )
        for settings in self.run_list("motion"):
            method, method_settings = self.mc_method_and_settings(settings)
            problems += _attempt(
                f"motion run {run_name(settings)}",
                lambda: motion_classes[method](**method_settings),
            )
        for settings in self.run_list("detection"):
            problems += _attempt(
                f"detection run {run_name(settings)}",
                lambda: _check_segmentation(
                    segmentation,
                    unsupported,
                    {**self.seg_config["settings"], **settings},
                ),
            )
        for settings in self.run_list("traces"):
            steps = ["fluorescence", "df_over_f"]
            steps.append(
                "background" if "background" in settings else "neuropil"
            )
            for step in steps:
                params = (
                    settings["background"]
                    if step == "background"
                    else self.step_params(settings, step)
                )
                problems += _attempt(
                    f"trace run {run_name(settings)} ({step})",
                    lambda: _check_extension(extensions[step], params),
                )
        return problems

    def run(self):
        frames = (
            f"first {self.num_frames} frames"
            if self.num_frames
            else "every frame"
        )
        tiffs = f"{len(self.tiff_paths)} TIFF(s)"
        say(f"{self.subject} / {self.session}: {tiffs}, {frames}")
        reader = self.mc_config["reader"]
        say(f"Reader: {reader} {self.mc_config['reader_kwargs']}")
        motion_channel = self.mc_config.get("motion_channel_name")
        say(f"Motion estimated on: {motion_channel or 'the same channel'}")
        self.motion_correction()
        self.detection()
        self.traces()
        self.save_results()


# --------------------------------------------------------------------------- #
# Report helpers
# --------------------------------------------------------------------------- #


def changed_settings(old, new, prefix=""):
    """Each setting that differs between two config sections, as
    (name, old, new).
    """
    rows = []
    for key in [*new, *(k for k in old if k not in new)]:
        before, after = old.get(key, "(not set)"), new.get(key, "(removed)")
        if isinstance(before, dict) and isinstance(after, dict):
            rows += changed_settings(before, after, f"{prefix}{key}.")
        elif before != after:
            rows.append((f"{prefix}{key}", before, after))
    return rows


def markdown_table(header, rows):
    out = ["| " + " | ".join(header) + " |", "|" + " --- |" * len(header)]
    out += [
        "| " + " | ".join(str(cell) for cell in row) + " |" for row in rows
    ]
    return "\n".join(out)


def results_table(table, chosen):
    """A results table as Markdown, numbers rounded, with the chosen run
    marked.
    """

    def cell(value):
        return f"{value:.3g}" if isinstance(value, float) else value

    rows = [
        ["✓" if run == chosen else "", f"`{run}`", *(cell(v) for v in row)]
        for run, row in zip(table.index, table.itertuples(index=False))
    ]
    return markdown_table(["chosen", "run", *table.columns], rows)


# --------------------------------------------------------------------------- #
# Checks against the installed photon-mosaic
# --------------------------------------------------------------------------- #


def _settings_classes():
    """The installed photon-mosaic's settings classes: the motion correction
    backends', suite2p detection's (with the settings it doesn't support
    changing) and the trace steps'.
    """
    from photon_mosaic.core import roianalyzer_core_extensions as extensions
    from photon_mosaic.preprocessing import (
        NormcorreRegistrationSettings,
        Suite2pRegistrationSettings,
    )
    from photon_mosaic.segmentation import suite2p_segmentation

    motion = {
        "suite2p": Suite2pRegistrationSettings,
        "normcorre": NormcorreRegistrationSettings,
    }
    steps = {
        "neuropil": extensions.NeuropilExtension,
        "background": extensions.BackgroundExtension,
        "fluorescence": extensions.FluorescenceExtension,
        "df_over_f": extensions.DfOverFExtension,
    }
    return (
        motion,
        suite2p_segmentation.Suite2pSegmentationSettings,
        getattr(suite2p_segmentation, "_UNSUPPORTED", ()),
        steps,
    )


def _attempt(label, check):
    """Run one check; return its problem, if any, as a list of one line."""
    try:
        check()
    except Exception as error:
        # A settings class's error: each rejected setting and why
        errors = getattr(error, "errors", None)
        if callable(errors):
            message = "; ".join(
                f"{'.'.join(map(str, e['loc'])) or 'settings'}: {e['msg']}"
                for e in errors()
            )
        else:
            message = str(error).strip().splitlines()[-1]
        return [f"{label}: {message}"]
    return []


def _check_segmentation(settings_class, unsupported, settings):
    """Validate detection settings as suite2p detection does when it runs,
    including the settings it refuses to change from their default.
    """
    validated = settings_class(**settings)
    changed = [
        name
        for name in unsupported
        if getattr(validated, name)
        != settings_class.model_fields[name].default
    ]
    if changed:
        raise ValueError(
            f"the installed photon-mosaic doesn't support changing {changed}"
        )


def _check_extension(extension, params):
    """Check a trace step's parameters against what the step accepts."""
    inspect.signature(extension._set_params).bind(None, **params)


def check_config(config):
    """Check a pipeline config's motion correction, detection and trace
    settings against the installed photon-mosaic. Return the problems.
    """
    motion_classes, segmentation, unsupported, extensions = _settings_classes()
    problems = []
    motion = config["motion_correction"]
    method = motion.get("method", "suite2p")
    if method not in motion_classes:
        problems.append(f"config motion_correction: unknown method {method!r}")
    else:
        problems += _attempt(
            "config motion_correction.settings",
            lambda: motion_classes[method](**(motion.get("settings") or {})),
        )
    seg_settings = dict(config["segmentation"].get("settings") or {})
    problems += _attempt(
        "config segmentation.settings",
        lambda: _check_segmentation(segmentation, unsupported, seg_settings),
    )
    for step, key in CONFIG_KEYS.items():
        params = config.get(key) or {}
        problems += _attempt(
            f"config {key}", lambda: _check_extension(extensions[step], params)
        )
    return problems


def report_check(problems, what):
    """Print the check's result, and exit with an error if it found any."""
    from importlib.metadata import version as package_version

    say(f"photon-mosaic {package_version('photon-mosaic')}")
    if not problems:
        say(f"OK: {what} are all accepted by the installed photon-mosaic.")
        return
    say(f"{len(problems)} problem(s) in {what}:")
    for problem in problems:
        say(f"  - {problem}")
    sys.exit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "inputs",
        nargs="?",
        help="The YAML file of the search's inputs, e.g. "
        "parameter_search/inputs.yaml",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Only check every run's settings, and the config's, against the "
        "installed photon-mosaic; run nothing",
    )
    parser.add_argument(
        "--check-config",
        metavar="CONFIG",
        help="Only check a pipeline config.yaml against the installed "
        "photon-mosaic, e.g. one a search saved, before running the pipeline",
    )
    args = parser.parse_args()
    if args.check_config:
        config = yaml.safe_load(Path(args.check_config).read_text())
        report_check(
            check_config(config), f"the settings of {args.check_config}"
        )
    elif args.inputs is None:
        parser.error("give the inputs file, or --check-config CONFIG")
    elif args.check:
        report_check(Search(args.inputs).check(), "the runs' settings")
    else:
        Search(args.inputs).run()


if __name__ == "__main__":
    main()
