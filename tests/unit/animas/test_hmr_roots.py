"""Multi-root watching and ignore patterns for the HMR service."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from animas.core import Context
from animas.fs import FsService, LocalFs
from animas.hmr import HmrService


def test_root_configuration(tmp_path: Any) -> None:
    ctx = Context()
    service = HmrService(
        ctx,
        {
            "root": str(tmp_path),
            "roots": [".", "plugins"],
            "ignored": ["**/node_modules", "*.pyc"],
        },
    )
    assert service.root == tmp_path.resolve()
    assert service.roots == (tmp_path.resolve(), (tmp_path / "plugins").resolve())
    with pytest.raises(TypeError, match="roots must be a non-empty list"):
        HmrService(ctx, {"roots": []})
    with pytest.raises(TypeError, match="roots must be a non-empty list"):
        HmrService(ctx, {"roots": "plugins"})


def test_classification_uses_every_root_and_ignores(tmp_path: Any) -> None:
    ctx = Context()
    service = HmrService(
        ctx,
        {
            "root": str(tmp_path),
            "roots": [".", "plugins"],
            "ignored": ["**/node_modules", "*.pyc", "cache", "sub/inner.py"],
        },
    )
    inside = tmp_path / "mod.py"
    second = tmp_path / "plugins" / "mod.py"
    outside = tmp_path.parent / "other.py"
    assert service._is_external_path(inside.resolve()) is False
    assert service._is_external_path(second.resolve()) is False
    assert service._is_external_path(outside.resolve()) is True
    assert service._is_ignored(tmp_path / "mod.py") is False
    assert service._is_ignored(tmp_path / "mod.pyc") is True
    assert service._is_ignored(tmp_path / "node_modules" / "x.py") is True
    assert service._is_ignored(tmp_path / "cache" / "x.py") is True
    assert service._is_ignored(tmp_path / "sub" / "inner.py") is True
    assert service._is_ignored(outside) is False


@pytest.mark.asyncio
async def test_multi_root_watch_lifecycle(tmp_path: Any) -> None:
    ctx = Context()
    ctx.use(FsService)
    await ctx.flush()
    LocalFs(ctx)
    service = HmrService(
        ctx,
        {
            "root": str(tmp_path),
            "roots": [".", "plugins"],
            "ignored": ["*.pyc"],
        },
    )
    service.start()
    assert service._active is True
    assert len(service._disposers) == 2
    service.stop()
    assert service._active is False
    assert service._disposers == []

    from animas.fs import WatchOptions

    watch_cfg: dict[str, Any] = {
        "enabled": True,
        "files": ["."],
        "debounce": 0.0,
    }
    service._watch_config = watch_cfg
    service._start_fs_watch()
    assert len(service._fs_watches) == 2
    service._stop_fs_watch(service._fs_watches)
    assert service._fs_watches == []
    assert WatchOptions(filter=["."]) is not None


@pytest.mark.asyncio
async def test_watch_ignores_filtered_changes(tmp_path: Any) -> None:
    ctx = Context()
    ctx.use(FsService)
    await ctx.flush()
    LocalFs(ctx)
    service = HmrService(ctx, {"root": str(tmp_path), "ignored": ["*.pyc"]})
    service._watch_config = {
        "enabled": True,
        "files": ["."],
        "debounce": 0.0,
    }
    service._start_fs_watch()
    service._fs_watches[0].emit("change", (tmp_path / "skip.pyc").as_uri())
    await asyncio.sleep(0)
    assert service._stashed == {}
    service._stop_fs_watch(service._fs_watches)


async def _watch_service(tmp_path: Any, debounce: float) -> Any:
    ctx = Context()
    ctx.use(FsService)
    await ctx.flush()
    LocalFs(ctx)
    service = HmrService(ctx, {"root": str(tmp_path)})
    service._watch_config = {"enabled": True, "files": ["."], "debounce": debounce}
    service._start_fs_watch()
    return service


@pytest.mark.asyncio
async def test_stop_cancels_pending_watch_flush(tmp_path: Any) -> None:
    """A change stashed inside the debounce window dies with the watch."""
    service = await _watch_service(tmp_path, 50.0)
    reconciled: list[Any] = []

    async def record(callback: Any = None) -> None:
        reconciled.append(callback)

    service.reconcile = record  # type: ignore[method-assign]
    service._fs_watches[0].emit("change", (tmp_path / "mod.py").as_uri())
    # Yield until the flush is scheduled instead of sleeping a fixed slice:
    # a 10 ms margin against a 20 ms debounce flakes on a loaded runner.
    for _ in range(100):
        if service._fs_flush_task is not None:
            break
        await asyncio.sleep(0)
    flush = service._fs_flush_task
    assert flush is not None
    service.stop()
    await asyncio.sleep(0)
    assert flush.cancelled()
    assert service._fs_flush_task is None
    # Outlive the debounce window: a cancelled flush must not reconcile.
    await asyncio.sleep(0.1)
    assert reconciled == []


@pytest.mark.asyncio
async def test_change_from_previous_watch_is_ignored_after_restart(
    tmp_path: Any,
) -> None:
    """A queued event from the previous watch must not stash into the new one."""
    service = await _watch_service(tmp_path, 20.0)
    reconciled: list[Any] = []

    async def record(callback: Any = None) -> None:
        reconciled.append(callback)

    service.reconcile = record  # type: ignore[method-assign]
    stale = service._fs_watches[0]
    # stop() empties the slot and a restart fills it again before the watcher
    # dispatches the queued event: _active is True, the list is a new one.
    service._fs_watches = []
    service._active = True
    stale.emit("change", (tmp_path / "mod.py").as_uri())
    await asyncio.sleep(0.05)
    assert service._fs_flush_task is None
    assert reconciled == []


@pytest.mark.asyncio
async def test_change_racing_stop_is_ignored(tmp_path: Any) -> None:
    """A change event already queued when stop() runs must not start a flush."""
    service = await _watch_service(tmp_path, 20.0)
    service._fs_watches[0].emit("change", (tmp_path / "mod.py").as_uri())
    # The watcher dispatches listeners through a task, so stop() now lands
    # before on_change runs: the stash it would build is already worthless.
    service.stop()
    await asyncio.sleep(0.01)
    assert service._fs_flush_task is None


@pytest.mark.asyncio
async def test_flush_past_the_debounce_window_drops_the_stash(tmp_path: Any) -> None:
    """A flush that was already past its sleep when stop() ran must not reconcile."""
    service = await _watch_service(tmp_path, 0.0)
    service.stop()
    reconciled: list[Any] = []

    async def record(callback: Any = None) -> None:
        reconciled.append(callback)

    service.reconcile = record  # type: ignore[method-assign]
    await service._flush_fs_watch({tmp_path / "late.py"})
    assert reconciled == []


@pytest.mark.asyncio
async def test_change_during_reconcile_does_not_cancel_it(tmp_path: Any) -> None:
    """A later change must not cancel an in-flight reconcile transaction."""
    service = await _watch_service(tmp_path, 0.0)
    calls: list[list[str]] = []
    started = asyncio.Event()
    release = asyncio.Event()
    # The real reconcile() holds _reconcile_lock across the whole
    # transaction, so concurrent flushes serialize instead of interleaving.
    # The fake must do the same: without it, which call appends first is
    # decided by asyncio.Event waiter wakeup order after release.set() --
    # an implementation detail, not something the flush machinery controls --
    # and the later change's call can land first (b.py before a.py).
    reconcile_lock = asyncio.Lock()

    async def reconcile(callback: Any = None) -> None:
        async with reconcile_lock:
            roots = sorted(path.name for path in (callback() if callback else ()))
            if not calls:
                started.set()
                await release.wait()
            calls.append(roots)

    service.reconcile = reconcile  # type: ignore[method-assign]
    service._fs_watches[0].emit("change", (tmp_path / "a.py").as_uri())
    await asyncio.wait_for(started.wait(), 1)
    assert service._fs_flush_task is None
    service._fs_watches[0].emit("change", (tmp_path / "b.py").as_uri())
    await asyncio.sleep(0.01)
    release.set()
    await asyncio.sleep(0.1)
    service.stop()
    assert calls[0] == ["a.py"]
    assert ["b.py"] in calls[1:]


def test_disjoint_roots_ignore_and_graph(tmp_path: Any) -> None:
    import sys
    from types import ModuleType

    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()
    (first / "pkg_a.py").write_text("VALUE = 1\n", encoding="utf-8")
    (second / "pkg_b.py").write_text("import pkg_a\n", encoding="utf-8")
    for name, path in (
        ("pkg_a", first / "pkg_a.py"),
        ("pkg_b", second / "pkg_b.py"),
    ):
        module = ModuleType(name)
        module.__file__ = str(path)
        sys.modules[name] = module

    ctx = Context()
    service = HmrService(
        ctx,
        {
            "root": str(first),
            "roots": [str(first), str(second)],
            "ignored": ["*.pyc", "cache"],
        },
    )
    try:
        assert service._is_ignored(second / "skip.pyc") is True
        assert service._is_ignored(second / "cache" / "mod.py") is True
        graph = service._build_graph()
        assert "pkg_a" in graph and "pkg_b" in graph
    finally:
        sys.modules.pop("pkg_a", None)
        sys.modules.pop("pkg_b", None)


@pytest.mark.asyncio
async def test_unloaded_file_in_secondary_root(tmp_path: Any) -> None:
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()
    candidate = second / "unloaded.py"
    candidate.write_text("VALUE = 1\n", encoding="utf-8")
    ctx = Context()
    service = HmrService(ctx, {"root": str(first), "roots": [str(first), str(second)]})
    await service._on_file_change("change", candidate)
    assert service._stashed == {}


def test_resolve_errors_are_contained(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = Context()
    service = HmrService(ctx, {"root": str(tmp_path)})
    original = Path.resolve

    def always_fail(self: Path, *args: Any, **kwargs: Any) -> Path:
        raise OSError("gone")

    monkeypatch.setattr(Path, "resolve", always_fail)
    assert service._root_for(tmp_path / "x.py") is None

    calls = 0

    def second_fails(self: Path, *args: Any, **kwargs: Any) -> Path:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("gone")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", second_fails)
    assert service._is_ignored(tmp_path / "x.py") is False


@pytest.mark.asyncio
async def test_run_exclusive_serializes_jobs(tmp_path: Any) -> None:
    ctx = Context()
    service = HmrService(ctx, {"root": str(tmp_path)})
    active = 0
    overlaps: list[int] = []

    async def job() -> None:
        nonlocal active
        active += 1
        await asyncio.sleep(0)
        overlaps.append(active)
        active -= 1

    await asyncio.gather(
        service.run_exclusive(job),
        service.run_exclusive(job),
    )
    assert overlaps == [1, 1]
