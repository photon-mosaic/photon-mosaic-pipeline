"""
Snakemake rule for motion correction with photon-mosaic.
"""

import inspect
from pathlib import Path
from typing import Optional

import photon_mosaic.extractors
from photon_mosaic import append_imaging
from photon_mosaic.preprocessing import compute_motion, register_motion


def run_motion_correction(
    tiff_paths: list[str],
    output_folder: Path,
    reader: str,
    reader_kwargs: Optional[dict] = None,
    method: str = "normcorre",
    settings: Optional[dict] = None,
    channel_name: Optional[str] = None,
    align_channel_name: Optional[str] = None,
    align_output_folder: Optional[Path] = None,
):
    """Estimate the motion of a session and save the registered movie.

    Every TIFF becomes one epoch of a single imaging object, so the motion
    is estimated once for the whole session. The registered movie is written
    to ``output_folder`` as a photon-mosaic binary folder, whose
    ``provenance.json`` also holds the estimated motion.

    With two channels, the motion can be estimated on one channel (e.g. a
    structural red channel) and applied to the functional one, like suite2p's
    ``align_by_chan2``. The registered functional channel goes to
    ``output_folder`` and is what the later steps use.

    Parameters
    ----------
    tiff_paths : list[str]
        The preprocessed TIFFs of the session, sorted by path.
    output_folder : Path
        The folder where the registered (functional) movie will be saved.
    reader : str
        Name of the ``photon_mosaic.extractors`` function that opens one
        TIFF, e.g. ``read_tiff_imaging``, ``read_scan_image_imaging`` or
        ``read_multi_tiff_multi_page``.
    reader_kwargs : dict, optional
        Extra arguments for the reader, e.g. ``sampling_frequency``.
    method : str, optional
        The motion correction backend. The default is "normcorre".
    settings : dict, optional
        Settings of the backend. The default is None, the backend defaults.
    channel_name : str, optional
        The functional channel of a multi-channel TIFF, as the reader names
        it (e.g. "Channel 1" for ScanImage). The default is None, for
        single-channel data.
    align_channel_name : str, optional
        The channel the motion is estimated on. The default is None, the
        functional channel itself.
    align_output_folder : Path, optional
        Where the registered align channel is saved, when it differs from
        the functional channel. The default is None, not saved.
    """
    functional = _read_session(reader, tiff_paths, reader_kwargs, channel_name)
    if align_channel_name is None or align_channel_name == channel_name:
        align = functional
    else:
        align = _read_session(
            reader, tiff_paths, reader_kwargs, align_channel_name
        )

    motion = compute_motion(imaging=align, method=method, settings=settings)

    registered = register_motion(
        imaging=functional, motion=motion, method=method
    )
    registered.save(format="binary", folder=output_folder, overwrite=True)

    if align is not functional and align_output_folder is not None:
        registered_align = register_motion(
            imaging=align, motion=motion, method=method
        )
        registered_align.save(
            format="binary", folder=align_output_folder, overwrite=True
        )


def _read_session(
    reader: str,
    tiff_paths: list[str],
    reader_kwargs: Optional[dict],
    channel_name: Optional[str],
):
    """Open the TIFFs of a session as one imaging object, one epoch each."""
    kwargs = dict(reader_kwargs or {})
    if channel_name is not None:
        kwargs["channel_name"] = channel_name
    imagings = [_read_tiff(reader, path, kwargs) for path in tiff_paths]
    # append_imaging needs at least two imaging objects
    return imagings[0] if len(imagings) == 1 else append_imaging(imagings)


def _read_tiff(reader: str, path: str, reader_kwargs: dict):
    """Open one TIFF, and only that TIFF, with ``reader``.

    ``file_paths`` is preferred when the reader takes it: given only
    ``file_path``, ``read_scan_image_imaging`` also opens the other files of
    the ScanImage series, which the pipeline already reads as their own
    epochs. ``read_multi_tiff_multi_page`` takes only ``file_paths``.
    """
    read = getattr(photon_mosaic.extractors, reader)
    if "file_paths" in inspect.signature(read).parameters:
        return read(file_paths=[str(path)], **reader_kwargs)
    return read(file_path=str(path), **reader_kwargs)
