"""Bare Workflow recovery across real process boundaries."""

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import textwrap

import pytest


TIMEOUT = 8


_WORKER = textwrap.dedent(r'''
    import asyncio
    import json
    import sys
    from pathlib import Path
    from quest import LocalFileSystemBlobStorage, PersistentHistory, Workflow, step

    root, app_root = Path(sys.argv[1]), Path(sys.argv[2])
    checkpoint, idempotent = sys.argv[3] == "checkpoint", sys.argv[4] == "safe"
    storage = LocalFileSystemBlobStorage(root)

    def read_json(path, default):
        return json.loads(path.read_text()) if path.exists() else default

    def write_json(path, value):
        path.write_text(json.dumps(value))

    @step
    async def completed_effect(argument):
        path = app_root / "completed.json"
        values = read_json(path, [])
        values.append(argument)
        write_json(path, values)
        return {"completed": argument}

    @step
    async def external_effect(key):
        # This application-owned file records attempts separately from committed
        # effects. Each update is visible before the readiness protocol message.
        attempts = app_root / "attempts.json"
        values = read_json(attempts, [])
        values.append(key)
        write_json(attempts, values)

        committed = app_root / "committed.json"
        records = read_json(committed, [])
        if idempotent:
            if key not in records:
                records.append(key)
        else:
            records.append(key)
        write_json(committed, records)

        if checkpoint:
            print("EFFECT_VISIBLE_BEFORE_RETURN", flush=True)
            await asyncio.Event().wait()
        return {"key": key}

    async def workflow(argument):
        prior = await completed_effect(argument)
        effect = await external_effect("charge:" + argument)
        return {"prior": prior, "effect": effect}

    async def main():
        async with Workflow(
            "bare-process-workflow", workflow, "same-argument",
            storage=PersistentHistory("bare-process-history", storage),
        ) as running:
            outcome = await asyncio.wait_for(running, 5)
        print("RESULT " + json.dumps(outcome), flush=True)

    asyncio.run(main())
''')


def _read_file(path):
    return json.loads(path.read_text()) if path.exists() else []


async def _stop_and_collect(process, stderr_file):
    """Kill/reap an interrupted worker and drain both pipes on every path."""
    if process.poll() is None:
        process.kill()
    try:
        stdout, _ = await asyncio.wait_for(
            asyncio.to_thread(process.communicate, timeout=TIMEOUT), TIMEOUT + 1
        )
    finally:
        stderr_file.flush()
        stderr_file.seek(0)
        stderr = stderr_file.read()
    return stdout, stderr


async def _run_worker(root, app_root, phase, policy):
    with tempfile.TemporaryFile(mode="w+t") as stderr_file:
        process = subprocess.Popen(
            [sys.executable, "-c", _WORKER, str(root), str(app_root), phase, policy],
            cwd=os.getcwd(),
            stdout=subprocess.PIPE,
            stderr=stderr_file,
            text=True,
        )
        try:
            try:
                stdout, _ = await asyncio.wait_for(
                    asyncio.to_thread(process.communicate, timeout=TIMEOUT), TIMEOUT + 1
                )
            except subprocess.TimeoutExpired as error:
                stdout, stderr = await _stop_and_collect(process, stderr_file)
                raise AssertionError(
                    f"{phase} worker timed out: stdout={stdout!r}, stderr={stderr!r}"
                ) from error
            stderr_file.flush()
            stderr_file.seek(0)
            stderr = stderr_file.read()
            assert process.returncode == 0, f"worker exit={process.returncode}; stderr={stderr}; stdout={stdout}"
            return stdout, stderr
        finally:
            if process.poll() is None:
                await _stop_and_collect(process, stderr_file)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("policy", "expected_commits"),
    [("unsafe", 2), ("safe", 1)],
    ids=["best-effort-duplicate", "application-idempotency-key"],
)
async def test_bare_workflow_process_recovery_and_effect_before_step_recording(
    tmp_path, policy, expected_commits
):
    # Scenarios CX09/ST10, plus bare-workflow cross-process durability: the first
    # process completes one public step, makes a later external effect visible,
    # then is killed while still inside that step. A fresh process rebuilds the
    # same Workflow entrypoint and arguments from filesystem-backed history.
    root = tmp_path / "quest-storage"
    app_root = tmp_path / "application-store"
    app_root.mkdir()

    with tempfile.TemporaryFile(mode="w+t") as stderr_file:
        first = subprocess.Popen(
            [sys.executable, "-c", _WORKER, str(root), str(app_root), "checkpoint", policy],
            cwd=os.getcwd(),
            stdout=subprocess.PIPE,
            stderr=stderr_file,
            text=True,
        )
        try:
            # The exact protocol line is emitted only after the external store
            # writes are visible and immediately before the unfinished step waits.
            try:
                line = await asyncio.wait_for(
                    asyncio.to_thread(first.stdout.readline), TIMEOUT
                )
            except asyncio.TimeoutError as error:
                output, stderr = await _stop_and_collect(first, stderr_file)
                raise AssertionError(f"checkpoint timeout: stdout={output!r}, stderr={stderr!r}") from error
            assert line == "EFFECT_VISIBLE_BEFORE_RETURN\n", (
                f"unexpected checkpoint output {line!r}; "
                f"exit={first.poll()}, stderr={stderr_file.read()!r}"
            )
            # Abrupt process termination is deliberately before context exit and
            # before the step can return; no filesystem-write interruption is simulated.
            first.kill()
            remainder, _ = await asyncio.wait_for(
                asyncio.to_thread(first.communicate, timeout=TIMEOUT), TIMEOUT + 1
            )
            stderr_file.flush()
            stderr_file.seek(0)
            first_stderr = stderr_file.read()
            assert first.returncode is not None
            assert remainder == "", f"unexpected first-process stdout: {remainder!r}; stderr={first_stderr}"
        finally:
            if first.poll() is None:
                await _stop_and_collect(first, stderr_file)

    # The externally visible completed-step witness and effect are read from
    # application-owned files, not from Quest's history representation.
    assert _read_file(app_root / "completed.json") == ["same-argument"]
    assert _read_file(app_root / "attempts.json") == ["charge:same-argument"]
    assert _read_file(app_root / "committed.json") == ["charge:same-argument"]

    # This new OS process creates new Workflow/storage/history objects. Its
    # normal public await returns the reconstructed workflow result.
    output, stderr = await _run_worker(root, app_root, "resume", policy)
    lines = output.splitlines()
    assert len(lines) == 1 and lines[0].startswith("RESULT "), f"stdout={output!r}; stderr={stderr}"
    assert json.loads(lines[0][len("RESULT "):]) == {
        "prior": {"completed": "same-argument"},
        "effect": {"key": "charge:same-argument"},
    }
    assert _read_file(app_root / "completed.json") == ["same-argument"]
    # Both policies retry the incomplete operation. Only the application's
    # idempotency-key store prevents a second committed effect; Quest itself
    # makes no exactly-once claim. These are ordinary process kills, not power-loss tests.
    assert _read_file(app_root / "attempts.json") == [
        "charge:same-argument", "charge:same-argument"
    ]
    assert len(_read_file(app_root / "committed.json")) == expected_commits
