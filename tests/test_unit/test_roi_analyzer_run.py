import numpy as np
import photon_mosaic as pm
import pytest

from photon_mosaic_pipeline.rules.roi_analyzer_run import (
    _save_traces_per_tiff,
    compute_extension,
)


class FakeImaging:
    """The two methods of an imaging that the split uses."""

    def __init__(self, frames_per_epoch):
        self.frames_per_epoch = frames_per_epoch

    def get_num_epochs(self):
        return len(self.frames_per_epoch)

    def get_num_frames(self, epoch_index):
        return self.frames_per_epoch[epoch_index]


def test_save_traces_per_tiff_gives_each_tiff_its_own_frames(tmp_path):
    """With uneven epochs, each part holds exactly its TIFF's frames, in
    order, for every ROI: the parts are (frames, rois) and put back
    together they are the whole trace, with nothing lost or repeated.

    Every value is unique (frame * 10 + roi), so a part cut in the wrong
    place, along the wrong axis or out of order does not match.
    """
    frames_per_epoch = [3, 5, 4]
    num_rois = 2
    traces = np.arange(sum(frames_per_epoch))[:, None] * 10 + np.arange(
        num_rois
    )

    _save_traces_per_tiff(
        traces, FakeImaging(frames_per_epoch), tmp_path, "fluorescence"
    )

    parts = [np.load(tmp_path / f"fluorescence_tiff{i}.npy") for i in range(3)]
    assert len(list(tmp_path.iterdir())) == 3
    assert [p.shape for p in parts] == [(3, 2), (5, 2), (4, 2)]
    np.testing.assert_array_equal(parts[0], traces[0:3])
    np.testing.assert_array_equal(parts[1], traces[3:8])
    np.testing.assert_array_equal(parts[2], traces[8:12])
    np.testing.assert_array_equal(np.concatenate(parts), traces)


@pytest.mark.parametrize("num_frames", [10, 14])
def test_save_traces_per_tiff_frame_count_mismatch(tmp_path, num_frames):
    """Traces shorter or longer than the TIFFs together cannot be split
    correctly, so nothing is saved."""
    traces = np.zeros((num_frames, 2))

    with pytest.raises(ValueError, match=f"{num_frames} frames"):
        _save_traces_per_tiff(
            traces, FakeImaging([3, 5, 4]), tmp_path, "fluorescence"
        )

    assert not any(tmp_path.iterdir())


def test_save_traces_per_tiff_single_tiff(tmp_path):
    """A session of one TIFF is saved whole."""
    traces = np.arange(10).reshape(5, 2)

    _save_traces_per_tiff(traces, FakeImaging([5]), tmp_path, "df_over_f")

    assert [p.name for p in tmp_path.iterdir()] == ["df_over_f_tiff0.npy"]
    np.testing.assert_array_equal(
        np.load(tmp_path / "df_over_f_tiff0.npy"), traces
    )


# photon-mosaic closes the files of a binary movie when the object is
# garbage collected, which pytest reports as an unraisable ResourceWarning
@pytest.mark.filterwarnings("ignore::pytest.PytestUnraisableExceptionWarning")
def test_split_multitiff_cuts_the_traces_at_the_epoch_boundaries(tmp_path):
    """Each TIFF is one epoch: with ``split_multitiff`` every saved part
    holds the frames of its own TIFF, in order, and nothing else.

    The movie has two epochs of 3 and 5 frames, so parts of equal length
    or cut anywhere else do not match.
    """
    rois, imaging, _ = pm.generate_imaging_with_rois(
        num_frames=8, height=32, width=32, num_rois=2, radius_range=(3, 5)
    )
    movie = pm.split_epoch_at_frames(imaging, 0, [3]).save(
        format="binary", folder=tmp_path / "movie"
    )
    pm.create_roi_analyzer(
        rois, movie, format="binary_folder", folder=tmp_path / "analyzer"
    )

    compute_extension(
        tmp_path / "analyzer",
        "fluorescence",
        {"use_neuropil": False},
        split_multitiff=True,
    )

    traces = np.load(
        tmp_path
        / "analyzer"
        / "extensions"
        / "fluorescence"
        / "fluorescence.npy"
    )
    folder = tmp_path / "split_multitiff"
    np.testing.assert_array_equal(
        np.load(folder / "fluorescence_tiff0.npy"), traces[:3]
    )
    np.testing.assert_array_equal(
        np.load(folder / "fluorescence_tiff1.npy"), traces[3:]
    )
    assert len(list(folder.iterdir())) == 2
    # 2 ROIs, so the shapes also show the cut is along frames, not ROIs
    assert np.load(folder / "fluorescence_tiff0.npy").shape == (3, 2)
    assert np.load(folder / "fluorescence_tiff1.npy").shape == (5, 2)
