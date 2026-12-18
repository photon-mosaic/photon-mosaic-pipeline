from types import SimpleNamespace

import photon_mosaic_pipeline.rules.motion_correction_run as rule


def _record_channels(monkeypatch):
    """Replace the reader and photon-mosaic's motion steps with stand-ins
    that record which channel the motion is estimated on and applied to.
    """
    channels = {}

    def read(file_path, channel_name=None):
        return SimpleNamespace(channel=channel_name)

    def compute_motion(imaging, method, settings):
        channels["estimated_on"] = imaging.channel
        return "motion"

    def register_motion(imaging, motion, method):
        channels["applied_to"] = imaging.channel
        return SimpleNamespace(save=lambda **kwargs: None)

    monkeypatch.setattr(
        rule.photon_mosaic.extractors, "read_channels", read, raising=False
    )
    monkeypatch.setattr(rule, "compute_motion", compute_motion)
    monkeypatch.setattr(rule, "register_motion", register_motion)
    return channels


def test_motion_estimated_on_motion_channel(monkeypatch, tmp_path):
    """With motion_channel_name, the motion is estimated on that channel and
    applied to the channel the reader opens.
    """
    channels = _record_channels(monkeypatch)

    rule.run_motion_correction(
        ["session.tif"],
        tmp_path,
        reader="read_channels",
        reader_kwargs={"channel_name": "Channel 1"},
        motion_channel_name="Channel 3",
    )

    assert channels == {"estimated_on": "Channel 3", "applied_to": "Channel 1"}


def test_motion_estimated_on_reader_channel_by_default(monkeypatch, tmp_path):
    """Without motion_channel_name, one channel is used for both."""
    channels = _record_channels(monkeypatch)

    rule.run_motion_correction(
        ["session.tif"],
        tmp_path,
        reader="read_channels",
        reader_kwargs={"channel_name": "Channel 1"},
    )

    assert channels == {"estimated_on": "Channel 1", "applied_to": "Channel 1"}


def _record_session(monkeypatch, frames_per_tiff):
    """Stand-ins for the reader, frame slicing and appending, recording which
    TIFFs are opened and the frames the session keeps.
    """
    opened = []

    def read(file_path):
        opened.append(file_path)
        return SimpleNamespace(
            frames=frames_per_tiff,
            get_total_frames=lambda: frames_per_tiff,
        )

    def frame_slice(imaging, start_frame, end_frame):
        frames = end_frame - start_frame
        return SimpleNamespace(frames=frames, get_total_frames=lambda: frames)

    def append_imaging(imagings):
        return SimpleNamespace(frames=sum(i.frames for i in imagings))

    monkeypatch.setattr(
        rule.photon_mosaic.extractors, "read_frames", read, raising=False
    )
    monkeypatch.setattr(rule, "frame_slice", frame_slice)
    monkeypatch.setattr(rule, "append_imaging", append_imaging)
    return opened


def test_num_frames_cuts_the_last_tiff_needed(monkeypatch):
    """The TIFFs are taken in order until there are enough frames, and the
    last one is cut to make up exactly num_frames.
    """
    opened = _record_session(monkeypatch, frames_per_tiff=400)

    session = rule.read_session(["a.tif", "b.tif", "c.tif", "d.tif"], "read_frames", None, 1000)

    assert session.frames == 1000
    assert opened == ["a.tif", "b.tif", "c.tif"]


def test_num_frames_stops_at_a_tiff_boundary(monkeypatch):
    """When whole TIFFs make up num_frames, none is cut and no more is opened."""
    opened = _record_session(monkeypatch, frames_per_tiff=400)

    session = rule.read_session(["a.tif", "b.tif", "c.tif"], "read_frames", None, 800)

    assert session.frames == 800
    assert opened == ["a.tif", "b.tif"]


def test_without_num_frames_every_tiff_is_kept(monkeypatch):
    opened = _record_session(monkeypatch, frames_per_tiff=400)

    session = rule.read_session(["a.tif", "b.tif"], "read_frames", None)

    assert session.frames == 800
    assert opened == ["a.tif", "b.tif"]
