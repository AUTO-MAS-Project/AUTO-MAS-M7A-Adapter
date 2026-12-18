"""实例页动作：失败必须以 PluginError 带用户可读原因，成功要写回最近结果。"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from auto_mas_core import PluginError

from m7a_adapter import actions


class _Cfg:
    """动作只读写这几个字段；用轻量替身避免激活整套宿主配置。"""

    def __init__(self, root: Path | None) -> None:
        self.Info = SimpleNamespace(Name="m7a", Path=root, InstalledVersion="")
        self.Update = SimpleNamespace(
            Source="GitHub",
            Channel="stable",
            MirrorChyanCDK="",
            LastResult="",
        )
        self.commits = 0

    async def commit(self) -> None:
        self.commits += 1


def _script(root: Path | None) -> _Cfg:
    return _Cfg(root)


def _fake_install(root: Path, *, agent: bool = True, gui: bool = True) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    if agent:
        (root / "m7a.exe").write_bytes(b"stub")
    if gui:
        (root / "March7th Launcher.exe").write_bytes(b"stub")
    (root / "assets" / "config").mkdir(parents=True, exist_ok=True)
    (root / "assets" / "config" / "version.txt").write_text(
        "v2026.12.10", encoding="utf-8"
    )
    return root


@pytest.fixture(autouse=True)
def _windows(monkeypatch):
    monkeypatch.setattr(actions.sys, "platform", "win32")


@pytest.mark.asyncio
async def test_open_client_without_path_raises_readable_plugin_error() -> None:
    script = _script(None)
    with pytest.raises(PluginError) as error:
        await actions.open_client(script)
    assert "请先在「基本信息」里选择三月七安装目录" in str(error.value)
    assert "打开客户端失败" in str(error.value)
    assert script.Update.LastResult == str(error.value)


@pytest.mark.asyncio
async def test_open_client_reports_missing_agent_cli(tmp_path: Path) -> None:
    root = _fake_install(tmp_path / "m7a", agent=False, gui=True)
    script = _script(root)
    with pytest.raises(PluginError) as error:
        await actions.open_client(script)
    assert "m7a.exe" in str(error.value)


@pytest.mark.asyncio
async def test_open_client_launches_gui_and_records_result(
    tmp_path: Path, monkeypatch
) -> None:
    root = _fake_install(tmp_path / "m7a")
    script = _script(root)
    launched: list[tuple[Path, Path]] = []

    def fake_launch(executable: Path, cwd: Path) -> str:
        launched.append((executable, cwd))
        return ""

    monkeypatch.setattr(actions, "_launch_with_manifest", fake_launch)
    message = await actions.open_client(script)
    assert "已打开三月七" in message
    assert launched == [(root / "March7th Launcher.exe", root)]
    assert script.Update.LastResult == message
    assert script.commits >= 1


@pytest.mark.asyncio
async def test_open_client_falls_back_to_assistant_exe(
    tmp_path: Path, monkeypatch
) -> None:
    root = _fake_install(tmp_path / "m7a", gui=False)
    (root / "March7th Assistant.exe").write_bytes(b"stub")
    script = _script(root)
    launched: list[Path] = []
    monkeypatch.setattr(
        actions,
        "_launch_with_manifest",
        lambda executable, cwd: launched.append(executable) or "",
    )
    await actions.open_client(script)
    assert launched == [root / "March7th Assistant.exe"]


@pytest.mark.asyncio
async def test_open_client_rejects_incomplete_install(tmp_path: Path) -> None:
    root = _fake_install(tmp_path / "m7a", gui=False)
    script = _script(root)
    with pytest.raises(PluginError) as error:
        await actions.open_client(script)
    assert "March7th Launcher.exe" in str(error.value)


@pytest.mark.asyncio
async def test_open_client_wraps_spawn_failure(tmp_path: Path, monkeypatch) -> None:
    root = _fake_install(tmp_path / "m7a")
    script = _script(root)

    def denied(executable, cwd):
        return "启动需要管理员权限，UAC 未获批准"

    monkeypatch.setattr(actions, "_launch_with_manifest", denied)
    with pytest.raises(PluginError) as error:
        await actions.open_client(script)
    assert "管理员权限" in str(error.value)


@pytest.mark.asyncio
async def test_discover_without_registered_install_is_readable(
    tmp_path: Path, monkeypatch
) -> None:
    script = _script(tmp_path)
    monkeypatch.setattr(actions, "load_installs", lambda: [])
    with pytest.raises(PluginError) as error:
        await actions.discover_install(script)
    assert "没有找到已登记的三月七安装" in str(error.value)


@pytest.mark.asyncio
async def test_discover_sets_path_and_version(tmp_path: Path, monkeypatch) -> None:
    root = _fake_install(tmp_path / "m7a")
    script = _script(None)
    monkeypatch.setattr(
        actions,
        "load_installs",
        lambda: [SimpleNamespace(path=root, last_seen="", version="v2026.12.10")],
    )
    message = await actions.discover_install(script)
    assert "已找到三月七安装" in message
    assert script.Info.Path == root
    assert script.Info.InstalledVersion == "2026.12.10"


@pytest.mark.asyncio
async def test_check_update_reports_host_error_as_plugin_error(
    tmp_path: Path, monkeypatch
) -> None:
    root = _fake_install(tmp_path / "m7a")
    script = _script(root)

    async def boom(*args, **kwargs):
        raise RuntimeError("Mirror 酱 CDK 无效")

    monkeypatch.setattr(actions, "check_update_api", boom)
    with pytest.raises(PluginError) as error:
        await actions.check_update(script)
    assert "检查更新失败" in str(error.value)
    assert "Mirror 酱 CDK 无效" in str(error.value)


@pytest.mark.asyncio
async def test_trigger_result_surfaces_action_error_message(
    isolated_app_paths, monkeypatch, tmp_path
):
    """经宿主触发器通道执行时，失败原因必须是可读文本，而不是只有类名。"""

    from app.config import ConfigCollection, config_manager
    from app.core import Config
    from app.core.background_tasks import BackgroundTaskRegistry
    from app.models.config import GameEntry, ScriptEntry
    from app.models.config.plugin_emulator import EmulatorEntry

    from m7a_adapter.config import M7AConfig, M7AUserConfig

    monkeypatch.setattr(config_manager, "_collections", {})
    games = ConfigCollection[GameEntry].build([EmulatorEntry], name="games")
    await games.activate()
    monkeypatch.setattr(Config, "GameConfig", games)
    scripts = ConfigCollection[ScriptEntry].build([M7AConfig], name="ScriptConfig")
    await scripts.activate()
    monkeypatch.setattr(Config, "ScriptConfig", scripts)
    # 账号页同名分组共用词表；关联集合供配置图遍历。
    from app.models.config import PlanEntry

    plans = ConfigCollection[PlanEntry].build([PlanEntry], name="PlanConfig")
    await plans.activate()
    monkeypatch.setattr(Config, "PlanConfig", plans)
    M7AConfig.related_config = {"games": games, "PlanConfig": plans}
    M7AUserConfig.related_config = M7AConfig.related_config

    sid = scripts.add(M7AConfig, payload={"Info": {"Name": "m7a"}})
    await scripts.commit()
    entry = scripts[sid]

    background = BackgroundTaskRegistry()
    config_manager.initialize_triggers(background, max_running=1)
    try:
        uid = config_manager.submit_trigger(
            entry, group="Action", field="CheckUpdate", value=True
        )
        assert await background.get_group("config-triggers").drain(10)
        # 新宿主通过后台任务注册表提供相同的触发结果，旧 SDK 仍由配置管理器返回。
        if hasattr(config_manager, "trigger_result"):
            result = config_manager.trigger_result(uid)
        else:
            result = background.public_result(uid)
    finally:
        await config_manager.shutdown_triggers()

    assert result is not None
    assert result.state == "failed"
    # 宿主只对 ReportableError 显示原文。
    assert result.error_code == "PluginError"
    assert "请先在「基本信息」里选择三月七安装目录" in (result.message or "")


def test_launch_with_manifest_uses_shell_execute(tmp_path: Path, monkeypatch) -> None:
    """两个入口都要求管理员权限：必须走 ShellExecute，直接 Popen 会 WinError 740。"""

    import ctypes

    root = tmp_path / "m7a"
    executable = root / "March7th Launcher.exe"
    root.mkdir()
    executable.write_bytes(b"stub")
    calls: list[tuple] = []

    class _Shell:
        @staticmethod
        def ShellExecuteW(hwnd, verb, path, params, cwd, show):
            calls.append((hwnd, verb, path, params, cwd, show))
            return 42

    class _WinDll:
        shell32 = _Shell

    monkeypatch.setattr(ctypes, "windll", _WinDll, raising=False)
    assert actions._launch_with_manifest(executable, root) == ""
    assert calls == [
        (None, "open", str(executable), None, str(root), 1),
    ]


def test_launch_with_manifest_reports_manager_denial(
    tmp_path: Path, monkeypatch
) -> None:
    """用户取消 UAC（ShellExecute 返回 5）要给出可操作提示，而不是裸错误码。"""

    import ctypes

    class _Shell:
        @staticmethod
        def ShellExecuteW(*args):
            return 5

    class _WinDll:
        shell32 = _Shell

    monkeypatch.setattr(ctypes, "windll", _WinDll, raising=False)
    message = actions._launch_with_manifest(tmp_path / "x.exe", tmp_path)
    assert "管理员权限" in message and "UAC" in message
