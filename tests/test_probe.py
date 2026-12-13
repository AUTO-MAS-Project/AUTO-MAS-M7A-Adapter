"""上游 --status / --list / --list-workflows 的解析与缓存。

输出样例取自 March7thAssistant v2026.12.10 的真实 CLI 契约（ASCII 转义、
--status 为缩进多行 JSON、--list 为单行数组、--list-workflows 为单行对象）。
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from m7a_adapter.cli import probe
from m7a_adapter.cli.errors import M7ACliError


def _status_payload(**overrides) -> dict:
    payload = {
        "schema": 1,
        "version": "v2026.12.10",
        "install_dir": r"D:\M7A",
        "data_dir": r"D:\M7A\userdata",
        "config_file": r"D:\M7A\userdata\config.yaml",
        "elevation": "uac",
        "first_run_completed": True,
        "game_path": r"D:\Star Rail\Game\StarRail.exe",
        "game_path_exists": True,
        "cloud_game_enable": False,
        "gui_running": False,
        "active_run": None,
        "recent_runs": [],
        "accounts": {
            "effective": True,
            "enabled": True,
            "current": "1001",
            "switch_methods": {"cn": "game"},
            "list": [
                {
                    "uid": "1001",
                    "name": "甲",
                    "rotate": True,
                    "server": "cn",
                    "switch_method": "game",
                    "issue": None,
                },
                {
                    "uid": "1002",
                    "name": "乙",
                    "rotate": True,
                    "server": "cn",
                    "switch_method": "snapshot",
                    "issue": "stale",
                },
            ],
        },
    }
    payload.update(overrides)
    return payload


@pytest.fixture(autouse=True)
def _clean_cache():
    probe.invalidate()
    yield
    probe.invalidate()


@pytest.mark.asyncio
async def test_status_parses_multiline_ascii_json(tmp_path: Path, monkeypatch):
    text = json.dumps(_status_payload(), ensure_ascii=True, indent=2)
    calls: list[list[str]] = []

    async def fake_run_json(root: Path, args: list[str]):
        calls.append(args)
        return json.loads(text)

    monkeypatch.setattr(probe, "_run_json", fake_run_json)
    snapshot = await probe.status(tmp_path)
    assert calls == [["--status"]]
    assert snapshot.version == "v2026.12.10"
    assert snapshot.elevation == "uac"
    assert snapshot.accounts_effective is True
    assert [item.uid for item in snapshot.account_items()] == ["1001", "1002"]
    assert snapshot.account_items()[1].issue == "stale"
    assert snapshot.blocking_reason() is None
    assert "UAC" in (snapshot.elevation_hint() or "")


@pytest.mark.asyncio
async def test_status_blocking_reasons(tmp_path: Path, monkeypatch):
    async def unconfirmed(root, args):
        return _status_payload(first_run_completed=False)

    monkeypatch.setattr(probe, "_run_json", unconfirmed)
    snapshot = await probe.status(tmp_path)
    assert "首次使用" in (snapshot.blocking_reason() or "")

    probe.invalidate()

    async def no_game(root, args):
        return _status_payload(game_path_exists=False, cloud_game_enable=False)

    monkeypatch.setattr(probe, "_run_json", no_game)
    snapshot = await probe.status(tmp_path)
    assert "游戏路径" in (snapshot.blocking_reason() or "")

    probe.invalidate()

    async def cloud(root, args):
        return _status_payload(game_path_exists=False, cloud_game_enable=True)

    monkeypatch.setattr(probe, "_run_json", cloud)
    assert (await probe.status(tmp_path)).blocking_reason() is None


@pytest.mark.asyncio
async def test_status_parses_recent_runs_and_filters_non_dict(
    tmp_path: Path, monkeypatch
):
    """停止后的结论依赖 recent_runs；非对象条目必须被过滤而不是带进运行器。"""

    async def fake(root, args, **_kwargs):
        return _status_payload(
            recent_runs=[{"run_id": "r-1", "status": "stopped"}, "junk", None]
        )

    monkeypatch.setattr(probe, "_run_json", fake)
    snapshot = await probe.status_fresh(tmp_path)
    assert snapshot.recent_runs == [{"run_id": "r-1", "status": "stopped"}]


@pytest.mark.asyncio
async def test_status_ignores_non_list_recent_runs(tmp_path: Path, monkeypatch):
    """上游返回数字等非法容器时不能抛 TypeError，按「没有记录」处理。"""

    async def fake(root, args, **_kwargs):
        return _status_payload(recent_runs=42)

    monkeypatch.setattr(probe, "_run_json", fake)
    snapshot = await probe.status_fresh(tmp_path)
    assert snapshot.recent_runs == []


@pytest.mark.asyncio
async def test_status_cache_and_invalidate(tmp_path: Path, monkeypatch):
    count = {"n": 0}

    async def counting(root, args):
        count["n"] += 1
        return _status_payload()

    monkeypatch.setattr(probe, "_run_json", counting)
    await probe.status(tmp_path)
    await probe.status(tmp_path)
    assert count["n"] == 1
    probe.invalidate(tmp_path)
    await probe.status(tmp_path)
    assert count["n"] == 2


@pytest.mark.asyncio
async def test_status_fresh_bypasses_cache(tmp_path: Path, monkeypatch):
    count = {"n": 0}

    async def counting(root, args):
        count["n"] += 1
        return _status_payload(active_run={"run_id": "r-1"})

    monkeypatch.setattr(probe, "_run_json", counting)
    await probe.status(tmp_path)
    fresh = await probe.status_fresh(tmp_path)
    assert count["n"] == 2
    assert fresh.active_run == {"run_id": "r-1"}


@pytest.mark.asyncio
async def test_tasks_and_workflows_parse_upstream_shapes(tmp_path: Path, monkeypatch):
    async def fake(root, args):
        if args == ["--list", "--json"]:
            return [
                {"id": "main", "name": "完整运行"},
                {"id": "routine", "name": "日常"},
                {"id": "", "name": "bad"},
            ]
        if args == ["--list-workflows", "--json"]:
            return {"workflows": ["每日", "周常"]}
        raise AssertionError(args)

    monkeypatch.setattr(probe, "_run_json", fake)
    tasks = await probe.tasks(tmp_path)
    assert [(item.value, item.label) for item in tasks] == [
        ("main", "完整运行"),
        ("routine", "日常"),
    ]
    workflows = await probe.workflows(tmp_path)
    assert [item.value for item in workflows] == ["每日", "周常"]


def test_parse_json_handles_prefixed_log_lines() -> None:
    text = "\n".join(
        [
            "[m7a] 提示行",
            '{"id": "main", "name": "完整运行"}',
        ]
    )
    payload = probe._parse_json(text)
    assert payload == {"id": "main", "name": "完整运行"}
    assert probe._parse_json("没有 JSON") is None


@pytest.mark.asyncio
async def test_run_json_error_surfaces_stderr(tmp_path: Path, monkeypatch):
    async def failing(root: Path, args: list[str], **kwargs):
        return type(
            "R",
            (),
            {
                "returncode": 1,
                "stdout": "",
                "stderr": "Traceback: 版本文件未找到",
                "timed_out": False,
            },
        )()

    monkeypatch.setattr("m7a_adapter.cli.process.run_raw", failing)
    with pytest.raises(M7ACliError) as error:
        await probe._run_json(tmp_path, ["--status"])
    assert "版本文件未找到" in str(error.value)


@pytest.mark.asyncio
async def test_account_options_without_effective_rotation(tmp_path: Path, monkeypatch):
    async def fake_status(root):
        return probe.UpstreamStatus(accounts={"effective": False, "list": []})

    monkeypatch.setattr(probe, "status", fake_status)
    options = await probe.account_options(tmp_path)
    assert [item.value for item in options] == [""]


@pytest.mark.asyncio
async def test_account_options_fall_back_when_status_fails(tmp_path: Path, monkeypatch):
    async def broken(root):
        raise M7ACliError("boom")

    monkeypatch.setattr(probe, "status", broken)
    options = await probe.account_options(tmp_path)
    assert [item.value for item in options] == [""]
    assert asyncio.iscoroutinefunction(probe.account_options)


def test_parse_json_tolerates_log_noise_around_multiline_status() -> None:
    payload = {
        "schema": 1,
        "version": "v2026.12.10",
        "accounts": {"list": []},
    }
    text = (
        "[m7a] 已开启免 UAC 运行\n"
        "警告: {示例} 不影响解析\n"
        + json.dumps(payload, ensure_ascii=True, indent=2)
        + "\n[m7a] 结束"
    )
    assert probe._parse_json(text) == payload


def test_parse_json_tolerates_noise_around_single_line_list() -> None:
    assert probe._parse_json('日志\n[{"id": "main", "name": "完整运行"}]\n尾部') == [
        {"id": "main", "name": "完整运行"}
    ]
