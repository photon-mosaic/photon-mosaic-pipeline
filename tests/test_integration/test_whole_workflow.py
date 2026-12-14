import os
import subprocess
from pathlib import Path

import numpy as np
import yaml

from photon_mosaic_pipeline import get_snakefile_path


def run_snakemake(workdir, configfile, dry_run=False):
    """Helper function to run snakemake with common parameters."""

    cmd = [
        "snakemake",
        "--cores",
        "1",
        "--verbose",
        "--keep-going",
        "-s",
        str(get_snakefile_path()),
        "--configfile",
        str(configfile),
        "--debug-dag",
    ]

    if dry_run:
        cmd.insert(1, "--dry-run")

    print(" ".join(cmd))

    if os.getenv("CI"):
        cmd.append("--nolock")
        cmd.append("--latency-wait")
        cmd.append("30")

    result = subprocess.run(
        cmd,
        cwd=workdir,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )

    return result


def check_output_files(workdir, map_of_tiffs, check_enhanced=False):
    """Helper function to check output files."""
    # Print full derivatives tree for debugging
    derivatives = workdir / "derivatives"
    print("\n=== Full derivatives tree ===")
    for p in sorted(derivatives.rglob("*")):
        print(f"  {p.relative_to(workdir)}")
    print("=== End derivatives tree ===\n")

    for subject_session, tiff_files in map_of_tiffs.items():
        subject, session = subject_session.split("/")

        for tiff in tiff_files:
            output_base = (
                workdir / "derivatives" / subject / session / "funcimg"
            )

            print(f"\n=== Checking files for {subject}/{session}/{tiff} ===")
            print(f"Checking for files in: {output_base}")
            print(
                "Directory contents:",
                list(output_base.iterdir())
                if output_base.exists()
                else "Directory does not exist",
            )
            print("=== End of Expected Output Files ===\n")

            extensions = output_base / "roi_analyzer" / "extensions"
            for output in (
                output_base / "motion_correction" / "traces_cached_seg0.raw",
                output_base / "segmentation" / "rois" / "roi_ids.npy",
                extensions / "neuropil" / "neuropil_masks.pkl",
                extensions / "fluorescence" / "fluorescence.npy",
                extensions / "df_over_f" / "df_over_f.npy",
            ):
                assert (
                    output.exists()
                ), f"Missing output: {output} for {subject}/{session}/{tiff}"

            if check_enhanced:
                enhanced_file = (
                    workdir
                    / "derivatives"
                    / subject
                    / session
                    / "funcimg"
                    / f"enhanced_{tiff}"
                )
                assert (
                    enhanced_file.exists()
                ), f"Missing enhanced output: {enhanced_file}"


def test_snakemake_dry_run(snake_test_env):
    """Test that snakemake can do a dry run."""
    print("\n=== Starting snakemake dry run test ===")
    print(f"Working directory: {snake_test_env['workdir']}")
    print(f"Config file: {snake_test_env['configfile']}")

    for path in Path(snake_test_env["workdir"]).glob("**/*"):
        print(f"  {path}")

    result = run_snakemake(
        snake_test_env["workdir"], snake_test_env["configfile"], dry_run=True
    )

    print(f"\n=== Snakemake return code: {result.returncode} ===")
    print(f"=== STDOUT ===\n{result.stdout}")
    print(f"=== STDERR ===\n{result.stderr}")

    assert result.returncode == 0, (
        f"Snakemake dry-run failed:\nSTDOUT:\n{result.stdout}\n"
        f"STDERR:\n{result.stderr}"
    )


def test_snakemake_execution(snake_test_env):
    """Test that snakemake can execute the workflow."""
    result = run_snakemake(
        snake_test_env["workdir"], snake_test_env["configfile"]
    )

    assert result.returncode == 0, (
        f"Snakemake execution failed:\nSTDOUT:\n{result.stdout}\n"
        f"STDERR:\n{result.stderr}"
    )

    print(f"STDOUT:\n{result.stdout}")
    print(f"STDERR:\n{result.stderr}")

    check_output_files(
        snake_test_env["workdir"],
        snake_test_env["map_of_tiffs"],
    )


def test_snakemake_with_contrast(snake_test_env, test_config_with_contrast):
    """
    Test that snakemake can execute the workflow with contrast enhancement
    preprocessing.
    """
    config = test_config_with_contrast.copy()
    config["project_path"] = str(snake_test_env["workdir"])

    config_path = Path(snake_test_env["workdir"]) / "config.yaml"
    with open(config_path, "w") as f:
        yaml.safe_dump(config, f, default_style='"', allow_unicode=True)

    result = run_snakemake(snake_test_env["workdir"], config_path)
    assert result.returncode == 0, (
        f"Snakemake execution with contrast enhancement failed:\nSTDOUT:\n"
        f"{result.stdout}\nSTDERR:\n{result.stderr}"
    )

    check_output_files(
        snake_test_env["workdir"],
        snake_test_env["map_of_tiffs"],
        check_enhanced=True,
    )


def test_photon_mosaic_pipeline_cli_dry_run(
    snake_test_env, run_photon_mosaic_pipeline
):
    """Test that photon-mosaic-pipeline can do a dry run."""
    result = run_photon_mosaic_pipeline(
        snake_test_env["workdir"],
        snake_test_env["configfile"],
    )

    assert result.returncode == 0, (
        f"photon-mosaic-pipeline CLI run failed:\nSTDOUT:\n{result.stdout}\n"
        f"STDERR:\n{result.stderr}"
    )


def test_photon_mosaic_pipeline_cli(
    snake_test_env, run_photon_mosaic_pipeline
):
    """Test the photon-mosaic-pipeline CLI end-to-end."""
    result = run_photon_mosaic_pipeline(
        snake_test_env["workdir"],
        snake_test_env["configfile"],
    )

    assert result.returncode == 0, (
        f"photon-mosaic-pipeline CLI run failed:\nSTDOUT:\n{result.stdout}\n"
        f"STDERR:\n{result.stderr}"
    )


def test_photon_mosaic_pipeline_cli_multi_session(
    snake_test_env, run_photon_mosaic_pipeline
):
    """Test that --multi-session-path processes several sessions of one
    subject as a single merged session."""
    workdir = snake_test_env["workdir"]
    subject = "sub-005_strain-BALBC_sex-M"
    sessions = sorted((workdir / "rawdata" / subject).glob("ses-*"))
    assert len(sessions) == 3

    configfile = snake_test_env["configfile"]
    config = yaml.safe_load(configfile.read_text())
    config["split_multitiff"] = True
    configfile.write_text(yaml.safe_dump(config))

    result = run_photon_mosaic_pipeline(
        workdir,
        configfile,
        extra_args=["--multi-session-path", *map(str, sessions)],
    )

    assert result.returncode == 0, (
        f"photon-mosaic-pipeline multi-session run failed:\nSTDOUT:\n"
        f"{result.stdout}\nSTDERR:\n{result.stderr}"
    )

    # Only the merged session is processed, not its sessions one by one
    merged = "ses-001and003and007"
    check_output_files(workdir, {f"{subject}/{merged}": ["recording.tif"]})
    for session in sessions:
        assert not (workdir / "derivatives" / subject / session.name).exists()

    # The motion-corrected movie has one epoch per session
    funcimg = workdir / "derivatives" / subject / merged / "funcimg"
    traces = funcimg.glob("motion_correction/traces_cached_seg*.raw")
    assert len(list(traces)) == 3

    # split_multitiff cuts the merged traces back into one part per
    # session. Every session holds the same TIFF, so the parts are equal
    # and together they are the whole trace.
    extensions = funcimg / "roi_analyzer" / "extensions"
    for name, path in [
        ("fluorescence", extensions / "fluorescence" / "fluorescence.npy"),
        ("df_over_f", extensions / "df_over_f" / "df_over_f.npy"),
    ]:
        whole = np.load(path)
        parts = [
            np.load(funcimg / "split_multitiff" / f"{name}_tiff{i}.npy")
            for i in range(3)
        ]
        assert [len(p) for p in parts] == [len(whole) // 3] * 3
        np.testing.assert_array_equal(np.concatenate(parts), whole)


def test_incremental_processing(snake_test_env, data_factory):
    """Test that adding a new TIFF only triggers processing of the new file."""
    # First run: process initial data
    result = run_snakemake(
        snake_test_env["workdir"], snake_test_env["configfile"]
    )
    assert result.returncode == 0, (
        f"Initial Snakemake execution failed:\nSTDOUT:\n{result.stdout}\n"
        f"STDERR:\n{result.stderr}"
    )

    print("\n=== Initial run completed successfully ===")

    # Add a new TIFF to the first subject/session
    rawdata_path = snake_test_env["workdir"] / "rawdata"
    first_subject = sorted(rawdata_path.glob("sub-*"))[0]
    first_session = sorted(first_subject.glob("ses-*"))[0]
    funcimg_path = first_session / "funcimg"

    new_tiff = funcimg_path / "recording_new.tif"
    master_tiff = Path(__file__).parent.parent / "data" / "master.tif"
    import shutil

    shutil.copy2(master_tiff, new_tiff)

    print(f"\n=== Added new TIFF: {new_tiff} ===")

    # Dry-run to see what Snakemake plans to do
    result_dry = run_snakemake(
        snake_test_env["workdir"], snake_test_env["configfile"], dry_run=True
    )

    assert result_dry.returncode == 0, (
        f"Dry-run after adding TIFF failed:\nSTDOUT:\n{result_dry.stdout}\n"
        f"STDERR:\n{result_dry.stderr}"
    )

    print(f"\n=== Dry-run output ===\n{result_dry.stdout}")
    print(f"\n=== Dry-run stderr ===\n{result_dry.stderr}")

    stdout = result_dry.stdout
    preprocessing_jobs = stdout.count("rule preprocessing")

    print(f"\n=== Preprocessing jobs to run: {preprocessing_jobs} ===")

    assert preprocessing_jobs == 1, (
        f"Expected only 1 preprocessing job for the new TIFF, "
        f"but found {preprocessing_jobs} jobs.\n"
        f"Dry-run output:\n{stdout}"
    )

    assert (
        "recording_new.tif" in stdout
    ), "Expected to find recording_new.tif in the dry-run output"

    print("\n=== Test passed: Only new TIFF will be processed ===")
