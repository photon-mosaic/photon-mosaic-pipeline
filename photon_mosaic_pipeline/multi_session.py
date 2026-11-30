"""
Combine several sessions into one merged session, so they are motion
corrected, segmented and extracted together as one movie (one epoch per
TIFF).

Sessions must follow NeuroBlueprint, at
``<main>/rawdata/sub-<subject>/ses-<session>/funcimg/``. Their TIFFs are
symlinked into a staging project under
``<main>/derivatives/photon-mosaic-pipeline/multisession/``, whose
``rawdata/<subject>/<merged session>/funcimg/`` the pipeline then runs on.
"""

import logging
import re
from pathlib import Path

from photon_mosaic_pipeline.paths_selection import (
    _DERIVATIVES,
    _PIPELINE_DIR,
    _RAWDATA,
)

logger = logging.getLogger(__name__)

# Session order comes from a "-t<N>" suffix (ses-2LM001_date-...-t0) or,
# failing that, a numeric session label (ses-001_date-...)
_T_SUFFIX = re.compile(r"-t(\d+)$")
_SES_NUMBER = re.compile(r"^ses-(\d+)(?:_|$)")


def find_session_folders(session_args):
    """Candidate session folders from the ``--multi-session-path`` values.

    Parameters
    ----------
    session_args : list[str]
        A single NeuroBlueprint project folder (holding ``rawdata/``), or
        several session folders.

    Returns
    -------
    list[Path]
        Several values are returned as given. For a project folder, every
        ``rawdata/sub-*/ses-*`` folder.
    """
    paths = [Path(p).resolve() for p in session_args]
    if len(paths) > 1:
        return paths

    rawdata = paths[0] / _RAWDATA
    if not rawdata.is_dir():
        raise FileNotFoundError(f"No {_RAWDATA}/ folder in {paths[0]}")
    return sorted(p for p in rawdata.glob("sub-*/ses-*") if p.is_dir())


def drop_excluded(folders, exclude_datasets=None, exclude_sessions=None):
    """Remove folders matching the ``dataset_discovery`` exclude patterns.

    Parameters
    ----------
    folders : list[Path]
        Candidate session folders.
    exclude_datasets : list[str] | None
        Regex patterns fully matched against each folder's subject folder
        name, as in ``find_raw_data_paths``.
    exclude_sessions : list[str] | None
        Regex patterns fully matched against each session folder name.

    Returns
    -------
    list[Path]
        ``folders`` without the excluded ones, in the same order.
    """
    kept = []
    for folder in folders:
        if any(
            re.fullmatch(p, folder.parent.name) for p in exclude_datasets or []
        ) or any(re.fullmatch(p, folder.name) for p in exclude_sessions or []):
            logger.info(f"Excluding folder by config pattern: {folder}")
        else:
            kept.append(folder)
    return kept


def order_sessions(folders):
    """Keep session folders and order them by their session number.

    Parameters
    ----------
    folders : list[Path]
        Candidate session folders. If any ends in ``-t<N>``, only those
        are kept and ordered by N; otherwise folders named
        ``ses-<NNN>_...`` (NNN all digits) are ordered by NNN. Other
        folders are skipped.

    Returns
    -------
    dict[Path, int]
        Session folder -> session number, in ascending order.
    """
    if any(_T_SUFFIX.search(f.name) for f in folders):
        pattern, label = _T_SUFFIX.search, "-t<N> suffix"
    else:
        pattern, label = _SES_NUMBER.match, "ses-<NNN> name"

    order = {}
    for folder in folders:
        match = pattern(folder.name)
        if match is None:
            logger.info(f"Skipping folder without {label}: {folder}")
        else:
            order[folder] = int(match.group(1))

    if not order:
        raise FileNotFoundError(
            f"No session folders ending in -t<N> or named ses-<NNN> among: "
            f"{folders}"
        )
    if len(set(order.values())) != len(order):
        raise ValueError(f"Duplicate session numbers in sessions: {order}")

    return dict(sorted(order.items(), key=lambda item: item[1]))


def merged_session_name(session_order):
    """NeuroBlueprint session name for a set of ordered sessions.

    Parameters
    ----------
    session_order : dict[Path, int]
        Session folder -> session number, as returned by
        ``order_sessions``.

    Returns
    -------
    str
        For ``-t<N>`` sessions, ``<base>_merge-t<first>to<last>`` for
        consecutive indices, otherwise every index is listed
        (``<base>_merge-t0t1t5``). ``<base>`` is the first session's name
        up to its first underscore (e.g. ``ses-2LM001``). For
        ``ses-<NNN>`` sessions, ``ses-001to003`` or
        ``ses-001and003and010``, keeping each label's zero padding.
    """
    first = next(iter(session_order))
    indices = list(session_order.values())
    consecutive = indices == list(range(indices[0], indices[-1] + 1))

    if not _T_SUFFIX.search(first.name):
        labels = [_SES_NUMBER.match(s.name).group(1) for s in session_order]
        if consecutive:
            return f"ses-{labels[0]}to{labels[-1]}"
        return "ses-" + "and".join(labels)

    base = first.name.split("_")[0]
    if consecutive:
        tag = f"t{indices[0]}to{indices[-1]}"
    else:
        tag = "".join(f"t{i}" for i in indices)
    return f"{base}_merge-{tag}"


def _sync_links(funcimg, links):
    """Make ``funcimg`` hold exactly the symlinks in ``links`` (link ->
    target). Existing links are kept, so snakemake doesn't see them as new;
    links from earlier runs to TIFFs since removed are dropped."""
    funcimg.mkdir(parents=True, exist_ok=True)
    for old_link in funcimg.iterdir():
        if old_link.is_symlink() and old_link not in links:
            old_link.unlink()
    for link, target in links.items():
        if not link.is_symlink():
            link.symlink_to(target)


def link_multi_session(session_args, config):
    """Symlink TIFFs from several sessions into one merged session.

    Parameters
    ----------
    session_args : list[str]
        A single project folder, or several session folders; see
        ``find_session_folders``.
    config : dict
        Configuration dictionary, used for ``dataset_discovery``'s
        ``tiff_patterns``, ``exclude_datasets`` and ``exclude_sessions``.

    Returns
    -------
    tuple[Path, Path]
        Root of a staging project holding
        ``rawdata/<subject>/<merged session>/funcimg/`` with the linked
        TIFFs, and ``<main>/derivatives``, where outputs go (so they land
        in ``<main>/derivatives/<subject>/<merged session>/``).
    """
    discovery = config["dataset_discovery"]
    folders = drop_excluded(
        find_session_folders(session_args),
        discovery.get("exclude_datasets"),
        discovery.get("exclude_sessions"),
    )
    session_order = order_sessions(folders)
    sessions = list(session_order)

    subject_folders = {s.parent for s in sessions}
    if len(subject_folders) > 1:
        raise ValueError(
            f"Sessions span several subjects {sorted(subject_folders)}; "
            "merge one subject at a time."
        )
    # <main>/rawdata/<subject>/<session>
    main, subject = sessions[0].parents[2], sessions[0].parent.name

    tiff_patterns = discovery.get("tiff_patterns", ["*.tif"])
    tiffs = sorted(
        {
            tiff
            for session in sessions
            for pattern in tiff_patterns
            for tiff in (session / "funcimg").glob(pattern)
        }
    )
    if not tiffs:
        raise FileNotFoundError(f"No TIFFs found in sessions: {sessions}")

    # Links are staged under derivatives/ so rawdata/ is left untouched
    session_name = merged_session_name(session_order)
    derivatives = main / _DERIVATIVES
    staging = (
        derivatives
        / _PIPELINE_DIR
        / "multisession"
        / f"{subject}_{session_name}"
    )
    funcimg = staging / _RAWDATA / subject / session_name / "funcimg"

    # Prefix with the zero-padded t-index and session name: the pipeline
    # sorts TIFF paths as strings and appends them as epochs in that order,
    # so this sets the concatenation order (t002 before t010) and avoids
    # clashes between sessions' file names
    width = len(str(max(session_order.values())))
    links = {}
    for tiff in tiffs:
        session = tiff.parents[1]
        name = (
            f"t{session_order[session]:0{width}d}_{session.name}_{tiff.name}"
        )
        links[funcimg / name] = tiff
    _sync_links(funcimg, links)
    logger.info(f"Linked {len(tiffs)} TIFF(s) into {funcimg}")

    return staging, derivatives
