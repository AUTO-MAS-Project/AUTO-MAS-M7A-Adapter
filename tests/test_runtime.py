"""调度层：目标解析、重试、结果写回、停止与安装锁。

真实宿主配置与运行树；只替换上游进程与探测，不触碰真实三月七。
"""

from __future__ import annotations

import asyncio
import inspect
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from app.config import ConfigCollection, config_manager
from app.models.config import PlanEntry, QueueConfig, ScriptEntry
from auto_mas_core import TaskMode
from auto_mas_core.host.core import Config

from m7a_adapter.cli.probe import UpstreamStatus
from m7a_adapter.cli.runner import RunResult
from m7a_adapter.config.script import M7AConfig
from m7a_adapter.config.user import M7AUserConfig
from m7a_adapter.tasks.expander import M7AExpander
from m7a_adapter.tasks.worker import M7AWorker


@pytest.fixture(autouse=True)
def _windows(monkeypatch):
    monkeypatch.setattr("m7a_adapter.installation.paths.sys.platform", "win32")


def _install_root(tmp_path: Path) -> Path:
    root = tmp_path / "m7a-install"
    (root / "assets" / "config").mkdir(parents=True)
    (root / "m7a.exe").write_bytes(b"fixture")
    (root / "March7th Assistant.exe").write_bytes(b"fixture")
    (root / "assets" / "config" / "version.txt").write_text(
        "v2026.12.10", encoding="utf-8"
    )
    return root


async def _collections(monkeypatch, root: Path):
    from app.models.config import GameEntry
    from app.models.config.plugin_emulator import EmulatorEntry

    monkeypatch.setattr(config_manager, "_collections", {})
    games = ConfigCollection[GameEntry].build([EmulatorEntry], name="games")
    await games.activate()
    monkeypatch.setattr(Config, "GameConfig", games)
    scripts = ConfigCollection[ScriptEntry].build([M7AConfig], name="ScriptConfig")
    await scripts.activate()
    plans = ConfigCollection[PlanEntry].build([PlanEntry], name="PlanConfig")
    await plans.activate()
    queues = ConfigCollection[QueueConfig].build([QueueConfig], name="QueueConfig")
    await queues.activate()
    monkeypatch.setattr(Config, "ScriptConfig", scripts)
    monkeypatch.setattr(Config, "PlanConfig", plans)
    monkeypatch.setattr(Config, "QueueConfig", queues)
    M7AConfig.related_config = {"PlanConfig": plans, "games": Config.GameConfig}
    M7AUserConfig.related_config = M7AConfig.related_config
    sid = scripts.add(M7AConfig, payload={"Info": {"Name": "m7a", "Path": str(root)}})
    await scripts.commit()
    user_id = scripts[sid].users.add(
        M7AUserConfig,
        payload={"Info": {"Name": "甲", "Task": "routine", "Account": ""}},
    )
    await scripts[sid].users.commit()
    return scripts, sid, user_id


class _FakeTaskBase:
    """宿主运行节点的最小替身：记录状态与日志。"""

    def __init__(self, **info):
        self.info = SimpleNamespace(**info)
        self.status = info.get("status", "等待")
        self.log = ""
        self.uid = info.get("uid", "node")

    async def set_state(self, **fields):
        for key, value in fields.items():
            setattr(self.info, key, value)
            if key == "status":
                self.status = value

    async def set_log(self, text):
        self.log = text

    async def append_log(self, text):
        self.log += text

    async def commit(self):
        return None

    async def add_log_record(self, *args, **kwargs):
        return None


class _FakeScriptInfo(_FakeTaskBase):
    def __init__(self, config):
        super().__init__(status="等待")
        self._config = config
        self.current = SimpleNamespace(index=None, log="")
        self.users = {}

    @property
    def user_list(self):
        return list(self.users.values())


def _expander(monkeypatch, scripts, sid, root):
    script = scripts[sid]
    script_info = _FakeScriptInfo(script)
    task_info = _FakeTaskBase(uid="task", status="running")
    task_info.mode = TaskMode.AUTO_PROXY
    script_info.task_info = task_info
    expander = M7AExpander.__new__(M7AExpander)
    # 只构造调度需要的状态，不走宿主 TaskBase 初始化。
    expander.script_info = script_info
    expander.script_config = script
    expander.task_info = task_info
    expander.context = SimpleNamespace(with_params=lambda params: params)
    expander._entered = False
    expander._skipped = None
    expander.game_session = None
    expander._user_config = None
    expander._user_ticket = None
    expander.cancelled = False
    expander.error = None
    expander._access = __import__("contextlib").ExitStack()
    expander._root = None
    expander._auto_update_done = True
    return expander, script_info, task_info


class _FakeUserNode:
    """TaskUserItem 的替身：记录状态、日志与用户锁调用。"""

    def __init__(self, user_entry) -> None:
        self.info = SimpleNamespace(
            user_id=str(user_entry.uid), name=user_entry.Info.Name, params={}
        )
        self.uid = str(user_entry.uid)
        self.status = "等待"
        self.log = ""
        self._log_records: list = []
        self._config_ref = lambda: user_entry

    async def set_state(self, **fields):
        for key, value in fields.items():
            if key == "status":
                self.status = value

    async def add_log_record(self, *args, **kwargs):
        self._log_records.append(args)

    async def commit(self):
        return None


def _user_node(user_entry) -> _FakeUserNode:
    return _FakeUserNode(user_entry)


def test_expander_and_worker_match_host_device_contract():
    """宿主 5.10.0b2.dev2 起显式传 ``device=``，签名漂移会让每次运行直接 TypeError。"""

    for func in (M7AExpander.__init__, M7AExpander.build_worker, M7AWorker.__init__):
        parameter = inspect.signature(func).parameters.get("device")
        assert parameter is not None, f"{func.__qualname__} 缺少 device 参数"
        assert parameter.kind is inspect.Parameter.KEYWORD_ONLY, (
            f"{func.__qualname__} 的 device 必须为仅关键字参数"
        )


def test_expander_forwards_device_to_host_and_worker(monkeypatch):
    """设备句柄由宿主传入，必须原样转交给 L4，不能吞掉或换默认值。"""

    from auto_mas_core import UserExpander

    seen: list = []

    def fake_super_init(self, script, config, *, device=None):
        seen.append(device)

    def fake_worker(expander, user, config, *, device=None):
        return device

    monkeypatch.setattr(UserExpander, "__init__", fake_super_init)
    monkeypatch.setattr("m7a_adapter.tasks.worker.M7AWorker", fake_worker)
    expander = M7AExpander("script", "config", device=None)
    assert seen == [None]
    assert expander.build_worker(object(), None, device=None) is None


@pytest.mark.asyncio
async def test_user_install_path_follows_parent_script(
    isolated_app_paths, monkeypatch, tmp_path
):
    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    user = scripts[sid].users[user_id]
    # 账号页的安装路径是虚拟字段：始终跟随所属托管，不落盘。
    assert user.Info.InstallPath == str(root)
    other = tmp_path / "another"
    other.mkdir()
    scripts[sid].Info.Path = other
    await scripts[sid].commit()  # 激活态配置的字段写入先暂存，条目提交后才生效
    assert scripts[sid].users[user_id].Info.InstallPath == str(other)


@pytest.mark.asyncio
async def test_script_runtime_name_follows_managed_name(
    isolated_app_paths, monkeypatch, tmp_path
):
    """宿主运行时读 info.name；它必须与托管页设置的名称一致。"""

    root = _install_root(tmp_path)
    scripts, sid, _ = await _collections(monkeypatch, root)
    assert scripts[sid].info.name == "m7a"

    scripts[sid].Info.Name = "三月七"
    await scripts[sid].commit()
    assert scripts[sid].info.name == "三月七"


@pytest.mark.asyncio
async def test_user_manage_trigger_opens_parent_client(
    isolated_app_paths, monkeypatch, tmp_path
):
    """账号页「配置三月七」沿用所属托管的安装目录打开图形界面。"""

    from m7a_adapter import actions

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    opened = []

    async def fake_open(script):
        opened.append(script.uid)
        return "已打开三月七"

    monkeypatch.setattr(actions, "open_client", fake_open)
    await scripts[sid].users[user_id]._configure_client()
    assert opened == [scripts[sid].uid]


@pytest.mark.asyncio
async def test_worker_retries_failed_run_then_succeeds(
    isolated_app_paths, monkeypatch, tmp_path
):
    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    user_entry = scripts[sid].users[user_id]
    user_entry.Data.LastStatus = ""
    node = _user_node(user_entry)
    worker = M7AWorker(expander, node, user_entry)
    worker.user_info = node
    worker.script_info = script_info
    worker.task_info = task_info

    failures = [
        RunResult(success=False, returncode=1, message="执行失败（退出码 1）"),
        RunResult(success=True, returncode=0, run_id="run-2", status="success"),
    ]
    calls: list = []

    async def fake_run_target(root_path, target, **kwargs):
        calls.append(target)
        return failures.pop(0)

    async def fake_send_result(**kwargs):
        return None

    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", fake_run_target)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", fake_send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.BUSY_RETRY_DELAY_SECONDS", 0.0)
    worker._sleep_or_stop = AsyncMock(return_value=False)

    await worker.main_logic()
    assert len(calls) == 2
    assert calls[0].task == "routine"
    assert node.status == "完成"
    assert user_entry.Data.LastRunId == "run-2"
    assert user_entry.Data.LastStatus == "完成"


@pytest.mark.asyncio
async def test_worker_does_not_retry_permanent_failures(
    isolated_app_paths, monkeypatch, tmp_path
):
    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    user_entry = scripts[sid].users[user_id]
    node = _user_node(user_entry)
    worker = M7AWorker(expander, node, user_entry)
    worker.user_info = node
    worker.script_info = script_info
    worker.task_info = task_info

    calls: list = []

    async def fake_run_target(root_path, target, **kwargs):
        calls.append(1)
        return RunResult(success=False, returncode=3, message="三月七首次使用尚未确认")

    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", fake_run_target)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.send_result", AsyncMock(return_value=None)
    )

    await worker.main_logic()
    assert len(calls) == 1
    assert node.status == "异常"
    assert "首次使用" in user_entry.Data.LastError


@pytest.mark.asyncio
async def test_worker_stop_marks_cancelled_without_retry(
    isolated_app_paths, monkeypatch, tmp_path
):
    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    user_entry = scripts[sid].users[user_id]
    node = _user_node(user_entry)
    worker = M7AWorker(expander, node, user_entry)
    worker.user_info = node
    worker.script_info = script_info
    worker.task_info = task_info

    async def fake_run_target(root_path, target, **kwargs):
        return RunResult(success=False, returncode=6, stopped=True, message="已停止")

    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", fake_run_target)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.send_result", AsyncMock(return_value=None)
    )
    await worker.main_logic()
    assert node.status == "已取消"


@pytest.mark.asyncio
async def test_worker_workflow_target_has_no_account(
    isolated_app_paths, monkeypatch, tmp_path
):
    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    user_entry = scripts[sid].users[user_id]
    user_entry.Info.TargetKind = "Workflow"
    user_entry.Info.Workflow = "每日"
    user_entry.Info.Account = "all"
    await user_entry.commit()
    assert user_entry.Info.TargetKind == "Workflow"
    assert user_entry.Info.Workflow == "每日"
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    node = _user_node(user_entry)
    worker = M7AWorker(expander, node, user_entry)
    worker.user_info = node
    worker.script_info = script_info
    worker.task_info = task_info

    seen: list = []

    async def fake_run_target(root_path, target, **kwargs):
        seen.append(target)
        return RunResult(success=True, returncode=0, run_id="r", status="success")

    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", fake_run_target)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.send_result", AsyncMock(return_value=None)
    )
    await worker.main_logic()
    assert seen[0].kind == "Workflow"
    assert seen[0].workflow == "每日"
    assert "--account" not in seen[0].cli_args()


@pytest.mark.asyncio
async def test_prepare_skips_when_upstream_busy(
    isolated_app_paths, monkeypatch, tmp_path
):
    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)

    from m7a_adapter.tasks import expander as expander_module

    class _Lock:
        def __enter__(self):
            return None

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(
        expander_module.script_install, "installation_access", lambda _root: _Lock()
    )
    monkeypatch.setattr(
        expander_module, "recover_pending", AsyncMock(return_value=False)
    )

    async def busy_status(_root):
        snapshot = UpstreamStatus()
        snapshot.active_run = {"run_id": "other"}
        return snapshot

    monkeypatch.setattr(expander_module.probe, "status_fresh", busy_status)
    skip = await expander.check()
    assert getattr(skip, "reason", "") and "已有任务在运行" in skip.reason


@pytest.mark.asyncio
async def test_prepare_requires_first_run_confirmation(
    isolated_app_paths, monkeypatch, tmp_path
):
    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)

    from m7a_adapter.tasks import expander as expander_module

    class _Lock:
        def __enter__(self):
            return None

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(
        expander_module.script_install, "installation_access", lambda _root: _Lock()
    )
    monkeypatch.setattr(
        expander_module, "recover_pending", AsyncMock(return_value=False)
    )

    async def unconfirmed(_root):
        snapshot = UpstreamStatus()
        snapshot.first_run_completed = False
        return snapshot

    monkeypatch.setattr(expander_module.probe, "status_fresh", unconfirmed)
    reason = await expander.check()
    assert isinstance(reason, str) and "首次使用" in reason


@pytest.mark.asyncio
async def test_expander_stop_requested_follows_host_cancellation(
    isolated_app_paths, monkeypatch, tmp_path
):
    """宿主 5.10.0b2.dev2 不再调用 on_stop_requested：只能看 cancelled 标记与任务状态。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    assert expander.stop_requested() is False
    # 先把任务标成 cancelled 再取消，是宿主 5.10.0b2.dev2 的停止路径。
    task_info.info.status = "cancelled"
    assert expander.stop_requested() is True
    task_info.info.status = "running"
    expander.cancelled = True
    assert expander.stop_requested() is True


@pytest.mark.asyncio
async def test_finish_result_persists_data_through_reload(
    isolated_app_paths, monkeypatch, tmp_path
):
    """Data 字段必须落盘：从配置存储重新读取也要能看到最近结果。"""

    from app.config import config_manager

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    user_entry = scripts[sid].users[user_id]
    node = _user_node(user_entry)
    worker = M7AWorker(expander, node, user_entry)
    worker.user_info = node
    worker.script_info = script_info
    worker.task_info = task_info

    async def ok_run(root_path, target, **kwargs):
        return RunResult(success=True, returncode=0, run_id="run-9", status="success")

    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", ok_run)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.send_result", AsyncMock(return_value=None)
    )
    await worker.main_logic()

    await script_info.commit()
    stored = config_manager.get_collection("ScriptConfig")
    reloaded = stored[sid].users[user_id]
    assert reloaded.Data.LastRunId == "run-9"
    assert reloaded.Data.LastStatus == "完成"
    assert reloaded.Data.LastFinishedAt


@pytest.mark.asyncio
async def test_stop_during_retry_backoff_is_recorded_cancelled(
    isolated_app_paths, monkeypatch, tmp_path
):
    """第一次尝试失败后等待重试时用户停止：记「已取消」，不记任务失败。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    user_entry = scripts[sid].users[user_id]
    node = _user_node(user_entry)
    worker = M7AWorker(expander, node, user_entry)
    worker.user_info = node
    worker.script_info = script_info
    worker.task_info = task_info

    async def failing_run(root_path, target, **kwargs):
        return RunResult(
            success=False, returncode=1, run_id="run-stopped", message="执行失败"
        )

    async def stop_now(_seconds):
        task_info.info.status = "cancelled"
        return True

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", failing_run)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    worker._sleep_or_stop = stop_now
    await worker.main_logic()
    assert node.status == "已取消"
    assert user_entry.Data.LastStatus == "已取消"
    # 已跑过上游：运行编号要写回，不能保留上一次运行的编号。
    assert user_entry.Data.LastRunId == "run-stopped"
    # 与 _finish_result 的取消路径一致：通知按「已取消」发出。
    send_result.assert_awaited_once()
    notified = send_result.await_args.kwargs["result"]
    assert notified.stopped is True and notified.success is False


@pytest.mark.asyncio
async def test_stop_before_first_attempt_does_not_send_result(
    isolated_app_paths, monkeypatch, tmp_path
):
    """还没开始任何尝试就停止：没有运行结果可通知，也不改写遗留的运行编号。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    user_entry = scripts[sid].users[user_id]
    user_entry.Data.LastRunId = "run-previous"
    await user_entry.commit()  # 激活态配置先暂存；落盘后才算「遗留的运行编号」
    node = _user_node(user_entry)
    worker = M7AWorker(expander, node, user_entry)
    worker.user_info = node
    worker.script_info = script_info
    worker.task_info = task_info

    async def never_run(root_path, target, **kwargs):
        raise AssertionError("不应启动上游")

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", never_run)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    # 宿主在取消前先把任务标成 cancelled。
    task_info.info.status = "cancelled"

    await worker.main_logic()
    assert node.status == "已取消"
    assert user_entry.Data.LastRunId == "run-previous"
    send_result.assert_not_awaited()


def _worker(monkeypatch, scripts, sid, root, user_id):
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    user_entry = scripts[sid].users[user_id]
    node = _user_node(user_entry)
    worker = M7AWorker(expander, node, user_entry)
    worker.user_info = node
    worker.script_info = script_info
    worker.task_info = task_info
    return worker, user_entry, node, task_info


def _status(run_status=None, *, run_id="run-cancelled", extra=None):
    """上游 --status 摘要的真实形状：只含 brief 字段，没有 parent_run_id。"""

    record = {"run_id": run_id, "status": run_status}
    if extra:
        record.update(extra)
    return UpstreamStatus(recent_runs=[record] if run_status else [])


def _cancelled_run(*, run_id=""):
    """替身 run_target：像真实路径那样先上报根运行编号，再被取消打断。"""

    async def run(root_path, target, **kwargs):
        if run_id:
            kwargs["on_run_id"](run_id)
        raise asyncio.CancelledError

    return run


@pytest.mark.asyncio
async def test_host_cancellation_recovers_run_record_and_reraises(
    isolated_app_paths, monkeypatch, tmp_path
):
    """宿主停止走取消传播：从上游运行记录补齐结论后再原样上抛，交给宿主收尾。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def stopped_status(root_path):
        return _status("stopped")

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.run_target", _cancelled_run(run_id="run-cancelled")
    )
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", stopped_status)

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "已取消"
    assert user_entry.Data.LastStatus == "已取消"
    # 已经开始过尝试：编号要写回、通知要发出，不能悄悄用上一次运行的数据。
    assert user_entry.Data.LastRunId == "run-cancelled"
    send_result.assert_awaited_once()
    notified = send_result.await_args.kwargs["result"]
    assert notified.stopped is True and notified.success is False


@pytest.mark.asyncio
async def test_cancellation_with_upstream_still_running_is_unconfirmed(
    isolated_app_paths, monkeypatch, tmp_path
):
    """运行记录仍是 running：必须报「未确认停止」，不能写「已取消」。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def running_status(root_path):
        return _status("running")

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.run_target", _cancelled_run(run_id="run-cancelled")
    )
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", running_status)

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "异常"
    assert user_entry.Data.LastStatus == "异常"
    assert "仍在运行" in user_entry.Data.LastError
    notified = send_result.await_args.kwargs["result"]
    assert notified.stop_unconfirmed is True


@pytest.mark.asyncio
async def test_cancellation_of_rotation_uses_parent_not_latest_child(
    isolated_app_paths, monkeypatch, tmp_path
):
    """轮流运行中点停：摘要没有父字段、锁已释放，只能按停前拿到的父编号匹配。

    真实摘要形如 ``recent_runs`` 的新在前列表：首号子记录是 ``success``，
    父任务被停后是 ``stopped``；若按最近一条取就会把整轮记成完成。
    """

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def rotation_status(root_path):
        # 父任务退出后锁释放，active_run 为空；摘要也不带 parent_run_id。
        return UpstreamStatus(
            recent_runs=[
                {"run_id": "run-child-1", "status": "success"},
                {"run_id": "run-parent", "status": "stopped"},
            ]
        )

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.run_target", _cancelled_run(run_id="run-parent")
    )
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", rotation_status)

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "已取消"
    assert user_entry.Data.LastStatus == "已取消"
    # 只能写父任务编号：子账号的 success 与编号都不属于本次整轮。
    assert user_entry.Data.LastRunId == "run-parent"
    notified = send_result.await_args.kwargs["result"]
    assert notified.success is False and notified.stopped is True


@pytest.mark.asyncio
async def test_cancellation_without_launch_id_never_borrows_lock_holder(
    isolated_app_paths, monkeypatch, tmp_path
):
    """拿不到本次启动编号：不借持锁者的记录与编号，无运行时才记「已取消」。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)
    user_entry.Data.LastRunId = "run-previous"
    await user_entry.commit()

    async def cancelled_run(root_path, target, **kwargs):
        # 启动输出里没有编号（例如根本没拿到入口输出）。
        raise asyncio.CancelledError

    async def no_active_run(_root):
        return UpstreamStatus()

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", cancelled_run)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", no_active_run)

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "已取消"
    assert user_entry.Data.LastStatus == "已取消"
    # 不借用持锁者的编号：保留上一次运行编号。
    assert user_entry.Data.LastRunId == "run-previous"
    notified = send_result.await_args.kwargs["result"]
    assert notified.success is False and notified.stopped is True


@pytest.mark.asyncio
async def test_cancellation_without_launch_id_and_foreign_run_is_unconfirmed(
    isolated_app_paths, monkeypatch, tmp_path
):
    """拿不到编号、锁是外部 B：只报「无法确认本轮是否已停止」，不指挥用户停 B。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def cancelled_run(root_path, target, **kwargs):
        raise asyncio.CancelledError

    async def foreign_active(_root):
        # 独立运行 B 正持锁：本轮编号还没认到，--status 只能读到 B。
        return UpstreamStatus(active_run={"run_id": "run-B"})

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", cancelled_run)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", foreign_active)

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "异常"
    assert user_entry.Data.LastStatus == "异常"
    notified = send_result.await_args.kwargs["result"]
    assert notified.stop_unconfirmed is True
    # 认不出归属：通知里出现「无法确认本轮是否已停止」，但不含 B 的编号，
    # 也不指挥用户去停 B——那不是本轮的运行。
    assert "无法确认本轮是否已停止" in notified.message
    assert "run-B" not in notified.message
    assert "请打开三月七确认并停止该任务" not in notified.message
    assert notified.run_id == ""
    assert user_entry.Data.LastRunId == ""


@pytest.mark.asyncio
async def test_cancellation_settles_with_captured_run_not_new_lock_holder(
    isolated_app_paths, monkeypatch, tmp_path
):
    """A 已停止、B 接锁后结算：只认停前拿到的 A 编号，不借 B 的成功记录。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def run_until_cancelled(root_path, target, **kwargs):
        kwargs["on_run_id"]("run-A")  # 停止指令发给了 A
        raise asyncio.CancelledError

    async def status_after_handover(root_path):
        # A 退出后 B 已接锁：锁持有者与最新记录都是 B。
        return UpstreamStatus(
            active_run={"run_id": "run-B"},
            recent_runs=[
                {"run_id": "run-B", "status": "success"},
                {"run_id": "run-A", "status": "stopped"},
            ],
        )

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", run_until_cancelled)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.probe.status_fresh", status_after_handover
    )

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "已取消"
    assert user_entry.Data.LastStatus == "已取消"
    # 结算用 A 的记录：编号是 A，通知不是 B 的成功。
    assert user_entry.Data.LastRunId == "run-A"
    notified = send_result.await_args.kwargs["result"]
    assert notified.success is False and notified.stopped is True


@pytest.mark.asyncio
async def test_cancellation_never_borrows_unrelated_success_record(
    isolated_app_paths, monkeypatch, tmp_path
):
    """没拿到本次编号（锁已释放）：绝不按时间借用最近的成功记录。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def child_only(root_path):
        # 真实摘要形状：无法区分这是轮流子账号还是别的运行。
        return UpstreamStatus(
            recent_runs=[{"run_id": "run-child-1", "status": "success"}]
        )

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.run_target", _cancelled_run(run_id="")
    )
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", child_only)

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "已取消"
    assert user_entry.Data.LastRunId == ""
    notified = send_result.await_args.kwargs["result"]
    assert notified.success is False and notified.stopped is True


@pytest.mark.asyncio
async def test_run_protected_swallows_settlement_failure(
    isolated_app_paths, monkeypatch, tmp_path
):
    """收尾自身抛错：swallow_errors 时只记日志，不从循环里冒出。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, _, _, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def failing_settlement():
        raise OSError("config commit failed")

    # 没有取消：失败被吞掉，函数正常返回「未收到取消」。
    assert (
        await worker._run_protected(failing_settlement(), swallow_errors=True) is False
    )
    # swallow_errors=False：失败原样重抛，调用方照常感知。
    with pytest.raises(OSError):
        await worker._run_protected(failing_settlement(), swallow_errors=False)


@pytest.mark.asyncio
async def test_run_protected_cancellation_with_failing_settlement(
    isolated_app_paths, monkeypatch, tmp_path
):
    """收尾进行中宿主取消、收尾随后失败：吞掉失败，返回「收到过取消」。

    ``asyncio.shield`` 在内层协程抛错时直接重抛该异常；若不处理，收尾失败
    会取代原本的取消路径，把「用户停止」变成「异常」。
    """

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, _, _, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    started = asyncio.Event()

    async def failing_settlement():
        started.set()
        await asyncio.sleep(0.05)
        raise OSError("config commit failed")

    outer = asyncio.create_task(
        worker._run_protected(failing_settlement(), swallow_errors=True)
    )
    await asyncio.wait_for(started.wait(), timeout=5)
    outer.cancel()
    # 收尾失败只记日志；返回值仍如实表示「期间收到过取消」。
    assert await asyncio.wait_for(outer, timeout=5) is True


@pytest.mark.asyncio
async def test_cancellation_with_failing_settlement_reports_user_stop(
    isolated_app_paths, monkeypatch, tmp_path
):
    """结算写入失败：main_logic 仍原样上抛取消，不把「用户停止」换成异常。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def cancelled_run(root_path, target, **kwargs):
        raise asyncio.CancelledError

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", cancelled_run)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)

    async def broken_record_user_state(*args, **kwargs):
        raise OSError("config commit failed")

    monkeypatch.setattr(worker.expander, "record_user_state", broken_record_user_state)

    # 取消原样上抛交给宿主收尾；结算失败只记日志，不改变上抛的异常类型。
    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()
    assert user_entry.Data.LastStatus == "已取消"


def test_record_for_run_matches_by_id_only():
    """摘要没有父子字段：只能按编号精确匹配，不能按顺序挑。"""

    records = [
        {"run_id": "run-child", "status": "success"},
        {"run_id": "run-parent", "status": "stopped"},
    ]
    assert M7AWorker._record_for_run(records, "run-parent")["status"] == "stopped"
    assert M7AWorker._record_for_run(records, "run-missing") == {}
    assert M7AWorker._record_for_run([None, "junk"], "run-parent") == {}


@pytest.mark.asyncio
async def test_cancellation_does_not_borrow_older_record(
    isolated_app_paths, monkeypatch, tmp_path
):
    """摘要里只有更早的运行：本次编号查不到记录时按停止收尾，不借用旧结论。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)
    user_entry.Data.LastRunId = "run-previous"
    await user_entry.commit()  # 激活态配置先暂存；落盘后才算「上一次运行」

    async def stale_status(root_path):
        return _status("success", run_id="run-old")

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.run_target", _cancelled_run(run_id="run-current")
    )
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", stale_status)

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "已取消"
    assert user_entry.Data.LastStatus == "已取消"
    # 本次编号来自停止时的锁持有者；旧运行的 success 不得被借用。
    assert user_entry.Data.LastRunId == "run-current"
    notified = send_result.await_args.kwargs["result"]
    assert notified.success is False and notified.stopped is True


@pytest.mark.asyncio
async def test_cancellation_probe_failure_falls_back_to_stopped(
    isolated_app_paths, monkeypatch, tmp_path
):
    """状态查询失败只能按用户停止收尾，不能把失败当成成功。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def broken_status(root_path):
        raise OSError("probe failed")

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.run_target", _cancelled_run(run_id="run-current")
    )
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", broken_status)

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "已取消"
    assert user_entry.Data.LastStatus == "已取消"
    notified = send_result.await_args.kwargs["result"]
    assert notified.success is False and notified.stopped is True


@pytest.mark.asyncio
async def test_cancellation_probe_timeout_falls_back_to_stopped(
    isolated_app_paths, monkeypatch, tmp_path
):
    """状态查询卡住：限时放弃，按用户停止收尾，不能拖住界面。"""

    from m7a_adapter.tasks import worker as worker_module

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def hanging_status(root_path):
        await asyncio.sleep(60)

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.run_target", _cancelled_run(run_id="run-current")
    )
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", hanging_status)
    monkeypatch.setattr(worker_module, "RECOVERY_PROBE_TIMEOUT_SECONDS", 0.05)

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "已取消"
    notified = send_result.await_args.kwargs["result"]
    assert notified.success is False and notified.stopped is True


@pytest.mark.asyncio
async def test_cancellation_tolerates_non_numeric_exit_code(
    isolated_app_paths, monkeypatch, tmp_path
):
    """上游摘要来自外部进程：坏的 exit_code 不能让停止结算崩掉。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def broken_exit_status(root_path):
        return _status(
            "failed", extra={"exit_code": "not-a-number", "reason": "账号失效"}
        )

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.run_target", _cancelled_run(run_id="run-cancelled")
    )
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.probe.status_fresh", broken_exit_status
    )

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    # 取消前上游已报告失败：如实记异常，不能写成功或「已取消」。
    assert node.status == "异常"
    assert "账号失效" in user_entry.Data.LastError


@pytest.mark.asyncio
async def test_cancellation_recovers_upstream_success(
    isolated_app_paths, monkeypatch, tmp_path
):
    """取消落在任务已经成功之后：按成功收尾，不写「已取消」。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def finished_status(root_path):
        return _status("success")

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.run_target", _cancelled_run(run_id="run-cancelled")
    )
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", finished_status)

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "完成"
    assert user_entry.Data.LastStatus == "完成"
    notified = send_result.await_args.kwargs["result"]
    assert notified.success is True


@pytest.mark.asyncio
async def test_cancellation_reports_failure_reported_before_stop(
    isolated_app_paths, monkeypatch, tmp_path
):
    """停止前上游已判失败：结论是异常，不是「已取消」。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def failed_status(root_path):
        return _status("failed", extra={"reason": "账号登录失效", "exit_code": 1})

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr(
        "m7a_adapter.tasks.worker.run_target", _cancelled_run(run_id="run-cancelled")
    )
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", failed_status)

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "异常"
    assert "账号登录失效" in user_entry.Data.LastError


@pytest.mark.asyncio
async def test_cancellation_interrupting_backoff_records_cancelled(
    isolated_app_paths, monkeypatch, tmp_path
):
    """退避等待被取消打断：上一次尝试的失败不升级成「异常」，停止就是「已取消」。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    async def failing_run(root_path, target, **kwargs):
        return RunResult(
            success=False, returncode=1, run_id="run-first", message="执行失败"
        )

    async def cancelled_sleep(_seconds):
        raise asyncio.CancelledError

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", failing_run)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    worker._sleep_or_stop = cancelled_sleep

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "已取消"
    assert user_entry.Data.LastStatus == "已取消"
    # 界面仍指向唯一跑过的那次尝试。
    assert user_entry.Data.LastRunId == "run-first"
    notified = send_result.await_args.kwargs["result"]
    assert notified.stopped is True and notified.success is False


@pytest.mark.asyncio
async def test_cancellation_on_retry_recovers_current_attempt(
    isolated_app_paths, monkeypatch, tmp_path
):
    """第一次失败后第二次尝试中被取消：按第二次的编号恢复，不能沿用第一次。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    calls = {"n": 0}

    async def run_until_cancelled(root_path, target, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            return RunResult(
                success=False, returncode=1, run_id="run-first", message="执行失败"
            )
        kwargs["on_run_id"]("run-cancelled")
        raise asyncio.CancelledError

    async def stopped_status(root_path):
        return _status("stopped")

    async def no_wait(_seconds):
        return False

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", run_until_cancelled)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", stopped_status)
    worker._sleep_or_stop = no_wait

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert calls["n"] == 2
    assert node.status == "已取消"
    # 界面必须指向第二次尝试的运行编号，而不是第一次。
    assert user_entry.Data.LastRunId == "run-cancelled"


@pytest.mark.asyncio
async def test_cancellation_after_timed_out_attempt_uses_latest_id(
    isolated_app_paths, monkeypatch, tmp_path
):
    """前一次超时也发过停止指令：本次编号必须是后一次，不能用旧的那个。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    calls = {"n": 0}

    async def run_until_cancelled(root_path, target, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            # 超时：run_raw 的清理会发停止指令并上报当时的运行编号。
            kwargs["on_run_id"]("run-timed-out")
            return RunResult(
                success=False,
                returncode=-1,
                run_id="run-timed-out",
                timed_out=True,
                message="运行超时",
            )
        kwargs["on_run_id"]("run-current")
        raise asyncio.CancelledError

    async def stopped_status(root_path):
        return UpstreamStatus(
            recent_runs=[
                {"run_id": "run-current", "status": "stopped"},
                {"run_id": "run-timed-out", "status": "failed"},
            ]
        )

    async def no_wait(_seconds):
        return False

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", run_until_cancelled)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", stopped_status)
    worker._sleep_or_stop = no_wait

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert calls["n"] == 2
    assert user_entry.Data.LastRunId == "run-current"


@pytest.mark.asyncio
async def test_cancellation_without_record_keeps_previous_attempt_message(
    isolated_app_paths, monkeypatch, tmp_path
):
    """本次尝试没有上游记录：结论是用户停止，但保留上一次尝试的失败消息。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, user_entry, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)

    calls = {"n": 0}

    async def run_until_cancelled(root_path, target, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            return RunResult(
                success=False, returncode=1, run_id="run-first", message="网络超时"
            )
        kwargs["on_run_id"]("run-cancelled")
        raise asyncio.CancelledError

    async def empty_status(root_path):
        return _status(None)

    async def no_wait(_seconds):
        return False

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", run_until_cancelled)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    monkeypatch.setattr("m7a_adapter.tasks.worker.probe.status_fresh", empty_status)
    worker._sleep_or_stop = no_wait

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "已取消"
    # 本次编号来自停前观察；消息仍说明停止前发生过什么。
    assert user_entry.Data.LastRunId == "run-cancelled"
    notified = send_result.await_args.kwargs["result"]
    assert notified.stopped is True
    assert notified.message == "网络超时"


def test_worker_keeps_its_own_cancelled_state():
    """本层自己结算取消，宿主不得再把账号节点一律改写成「已取消」。"""

    assert M7AWorker.mark_user_cancelled is False


@pytest.mark.asyncio
async def test_finish_clears_running_account_when_cancelled(
    isolated_app_paths, monkeypatch, tmp_path
):
    """取消落在主流程之外（检查/准备阶段）时，节点不能停在「运行」。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, _, node, task_info = _worker(monkeypatch, scripts, sid, root, user_id)
    node.status = "运行"
    task_info.info.status = "cancelled"

    await worker.finish()
    assert node.status == "已取消"


@pytest.mark.asyncio
async def test_final_task_clears_waiting_account_when_cancelled_before_entering(
    isolated_app_paths, monkeypatch, tmp_path
):
    """首次 set_state("运行") 之前点停止：finish() 不可达，final_task 必须兜底。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, _, node, task_info = _worker(monkeypatch, scripts, sid, root, user_id)
    worker._entered = False
    node.status = "等待"
    task_info.info.status = "cancelled"

    await worker.final_task()

    assert node.status == "已取消"


@pytest.mark.asyncio
async def test_final_task_leaves_waiting_account_alone_without_stop(
    isolated_app_paths, monkeypatch, tmp_path
):
    """没有停止请求时，final_task 不能改动未被派发的账号状态。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, _, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)
    worker._entered = False
    node.status = "等待"

    await worker.final_task()

    assert node.status == "等待"


@pytest.mark.asyncio
async def test_finish_leaves_completed_account_alone(
    isolated_app_paths, monkeypatch, tmp_path
):
    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    worker, _, node, _ = _worker(monkeypatch, scripts, sid, root, user_id)
    node.status = "完成"

    await worker.finish()
    assert node.status == "完成"


@pytest.mark.asyncio
async def test_cancellation_after_successful_attempt_keeps_success(
    isolated_app_paths, monkeypatch, tmp_path
):
    """停止落在成功之后：已跑完的尝试按成功收尾，不能被取消改写成「已取消」。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    user_entry = scripts[sid].users[user_id]
    node = _user_node(user_entry)
    worker = M7AWorker(expander, node, user_entry)
    worker.user_info = node
    worker.script_info = script_info
    worker.task_info = task_info

    async def ok_run(root_path, target, **kwargs):
        return RunResult(success=True, returncode=0, run_id="run-ok", status="success")

    calls = 0

    async def flaky_flush(now=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise asyncio.CancelledError

    send_result = AsyncMock(return_value=None)
    monkeypatch.setattr("m7a_adapter.tasks.worker.run_target", ok_run)
    monkeypatch.setattr("m7a_adapter.tasks.worker.send_result", send_result)
    worker._flush_log = flaky_flush

    with pytest.raises(asyncio.CancelledError):
        await worker.main_logic()

    assert node.status == "完成"
    assert user_entry.Data.LastStatus == "完成"
    send_result.assert_awaited_once()
    assert send_result.await_args.kwargs["result"].success is True


@pytest.mark.asyncio
async def test_sleep_or_stop_returns_true_when_host_cancelled(
    isolated_app_paths, monkeypatch, tmp_path
):
    """重试等待里停止：宿主只置状态并取消任务，等待必须及时返回而不是睡满。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, _, task_info = _expander(monkeypatch, scripts, sid, root)
    user_entry = scripts[sid].users[user_id]
    worker = M7AWorker(expander, _user_node(user_entry), user_entry)

    task_info.info.status = "cancelled"
    assert await worker._sleep_or_stop(30.0) is True


@pytest.mark.asyncio
async def test_sleep_or_stop_waits_full_delay_when_running(
    isolated_app_paths, monkeypatch, tmp_path
):
    """没有停止请求时必须睡满退避时间，不能提前进入下一次尝试。"""

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, _, _ = _expander(monkeypatch, scripts, sid, root)
    user_entry = scripts[sid].users[user_id]
    worker = M7AWorker(expander, _user_node(user_entry), user_entry)

    await worker._sleep_or_stop(0.01)
    assert worker._stopped() is False


@pytest.mark.asyncio
async def test_log_window_is_bounded(isolated_app_paths, monkeypatch, tmp_path):
    """长任务输出必须走滚动窗口，不能无限增长调度台日志字符串。"""

    from m7a_adapter.tasks.worker import LOG_WINDOW_LINES

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    user_entry = scripts[sid].users[user_id]
    worker = M7AWorker(expander, _user_node(user_entry), user_entry)
    worker.script_info = script_info

    for index in range(LOG_WINDOW_LINES * 3):
        await worker._output_line(f"第 {index} 行")
    await worker._flush_log()
    assert len(worker._window) == LOG_WINDOW_LINES
    assert script_info.log.count("\n") == LOG_WINDOW_LINES - 1
    assert script_info.log.endswith(f"第 {LOG_WINDOW_LINES * 3 - 1} 行")


@pytest.mark.asyncio
async def test_auto_update_blocking_outcome_stops_task(
    isolated_app_paths, monkeypatch, tmp_path
):
    """回滚也失败时（blocking=True），必须阻止任务启动，而不是在半更新的目录上继续跑。"""

    from m7a_adapter.installation.update import UpdateOutcome

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    expander._auto_update_done = False

    from m7a_adapter.tasks import expander as expander_module

    seen: dict = {}

    async def fake_update(root_path, **kwargs):
        seen.update(kwargs)
        seen["root"] = root_path
        return UpdateOutcome(
            checked=True,
            updated=False,
            blocking=True,
            message="更新失败且回滚未完成",
        )

    monkeypatch.setattr(expander_module, "install_update", fake_update)
    monkeypatch.setattr(
        expander_module, "Config", SimpleNamespace(proxy=None), raising=False
    )
    with pytest.raises(RuntimeError, match="回滚未完成"):
        await expander._auto_update_if_needed(root)
    # 三个入口都要带上宿主代理与取消检查，不能绕开宿主设置。
    assert seen["proxy"] is None
    assert callable(seen["should_abort"])


@pytest.mark.asyncio
async def test_auto_update_non_blocking_failure_keeps_running(
    isolated_app_paths, monkeypatch, tmp_path
):
    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    expander._auto_update_done = False

    from m7a_adapter.installation.update import UpdateOutcome
    from m7a_adapter.tasks import expander as expander_module

    async def fake_update(root_path, **kwargs):
        return UpdateOutcome(checked=True, updated=False, message="已是最新版本")

    monkeypatch.setattr(expander_module, "install_update", fake_update)
    monkeypatch.setattr(
        expander_module, "Config", SimpleNamespace(proxy=None), raising=False
    )
    await expander._auto_update_if_needed(root)
    assert expander.script_config.Info.InstalledVersion == "2026.12.10"


@pytest.mark.asyncio
async def test_auto_update_unknown_download_state_stops_task(
    isolated_app_paths, monkeypatch, tmp_path
):
    """FluxdownCancelUnconfirmed 表示后台写入权未知，不能吞掉后照常运行。"""

    from auto_mas_core.host.utils_common_fluxdown_cli import FluxdownCancelUnconfirmed

    root = _install_root(tmp_path)
    scripts, sid, user_id = await _collections(monkeypatch, root)
    expander, script_info, task_info = _expander(monkeypatch, scripts, sid, root)
    expander._auto_update_done = False

    from m7a_adapter.tasks import expander as expander_module

    async def fake_update(root_path, **kwargs):
        raise FluxdownCancelUnconfirmed("后台仍在写")

    monkeypatch.setattr(expander_module, "install_update", fake_update)
    monkeypatch.setattr(
        expander_module, "Config", SimpleNamespace(proxy=None), raising=False
    )
    with pytest.raises(RuntimeError, match="状态无法确认"):
        await expander._auto_update_if_needed(root)
