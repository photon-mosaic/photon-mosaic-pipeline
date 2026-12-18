"""
Snakemake rule for motion correction with photon-mosaic.
"""

from pathlib import Path
from typing import Optional

import photon_mosaic.extractors
from photon_mosaic import append_imaging, frame_slice
from photon_mosaic.preprocessing import compute_motion, register_motion


def run_motion_correction(
    tiff_paths: list[str],
    output_folder: Path,
    reader: str,
    reader_kwargs: Optional[dict] = None,
    method: str = "suite2p",
    settings: Optional[dict] = None,
    motion_channel_name: Optional[str] = None,
    num_frames: Optional[int] = None,
):
    """Estimate the motion of a session and save the registered movie.

    Every TIFF becomes one epoch of a single imaging object, so the motion
    is estimated once for the whole session. The registered movie is written
    to ``output_folder`` as a photon-mosaic binary folder, whose
    ``provenance.json`` also holds the estimated motion.

    Parameters
    ----------
    tiff_paths : list[str]
        The preprocessed TIFFs of the session, sorted by path.
    output_folder : Path
        The folder where the registered movie will be saved.
    reader : str
        Name of the ``photon_mosaic.extractors`` function that opens one
        TIFF, e.g. ``read_tiff_imaging`` or ``read_scan_image_imaging``.
    reader_kwargs : dict, optional
        Extra arguments for the reader, e.g. ``sampling_frequency``, or the
        ``channel_name`` of the channel to register and save.
    method : str, optional
        The motion correction backend. The default is "suite2p".
    settings : dict, optional
        Settings of the backend. The default is None, the backend defaults.
    motion_channel_name : str, optional
        For a recording that saved several channels, the channel to estimate
        the motion on, e.g. a structural channel, when it isn't the one in
        ``reader_kwargs``. The motion is then applied to that channel. The
        default is None, the channel in ``reader_kwargs``.
    num_frames : int, optional
        Only correct the first ``num_frames`` frames of the session, read in
        place from the TIFFs, e.g. to test settings on part of a recording.
        The default is None, every frame.
    """
    imaging, motion = estimate_motion(
        tiff_paths,
        reader,
        reader_kwargs,
        method,
        settings,
        motion_channel_name,
        num_frames,
    )
    registered = register_motion(imaging=imaging, motion=motion, method=method)
    registered.save(format="binary", folder=output_folder, overwrite=True)


def estimate_motion(
    tiff_paths: list[str],
    reader: str,
    reader_kwargs: Optional[dict] = None,
    method: str = "suite2p",
    settings: Optional[dict] = None,
    motion_channel_name: Optional[str] = None,
    num_frames: Optional[int] = None,
):
    """Estimate the motion of a session without registering it.

    Takes the arguments of :func:`run_motion_correction`, but saves nothing:
    the registered movie can be made later with ``register_motion``, which
    applies the motion lazily, as frames are read.

    Returns
    -------
    imaging : BaseImaging
        The session, on the channel the motion is applied to.
    motion : Motion
        The estimated motion.
    """
    imaging = read_session(tiff_paths, reader, reader_kwargs, num_frames)
    reference = imaging
    if motion_channel_name is not None:
        reference = read_session(
            tiff_paths,
            reader,
            {**(reader_kwargs or {}), "channel_name": motion_channel_name},
            num_frames,
        )
    motion = compute_motion(imaging=reference, method=method, settings=settings)
    return imaging, motion


def read_session(tiff_paths, reader, reader_kwargs, num_frames=None):
    """Open the TIFFs of a session as one imaging object, one epoch per TIFF.

    Parameters
    ----------
    tiff_paths : list[str]
        The TIFFs of the session, sorted by path.
    reader : str
        Name of the ``photon_mosaic.extractors`` function that opens one TIFF.
    reader_kwargs : dict or None
        Extra arguments for the reader.
    num_frames : int, optional
        Keep only the first ``num_frames`` frames of the session: the TIFFs
        are opened in order until there are enough, and the last one is cut.
        Frames are read lazily, so nothing is copied. None keeps every frame.
    """
    read = getattr(photon_mosaic.extractors, reader)
    imagings = []
    frames_left = num_frames
    for path in tiff_paths:
        tiff_imaging = read(file_path=str(path), **(reader_kwargs or {}))
        if frames_left is not None:
            if tiff_imaging.get_total_frames() > frames_left:
                tiff_imaging = frame_slice(tiff_imaging, 0, frames_left)
            frames_left -= tiff_imaging.get_total_frames()
        imagings.append(tiff_imaging)
        if frames_left is not None and frames_left <= 0:
            break
    # append_imaging needs at least two imaging objects
    return imagings[0] if len(imagings) == 1 else append_imaging(imagings)
