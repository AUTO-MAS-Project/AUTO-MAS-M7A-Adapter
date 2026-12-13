"""命令行参数、输出转发、退出码与运行记录判定。"""

from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path

import pytest

from m7a_adapter.cli.errors import (
    EXIT_BUSY,
    EXIT_ELEVATION_FAILED,
    EXIT_FAILED,
    EXIT_FIRST_RUN_REQUIRED,
    EXIT_STOPPED,
    EXIT_USAGE,
    M7ACliError,
    exit_reason,
    is_retryable_exit,
)
from m7a_adapter.cli.probe import UpstreamStatus
from m7a_adapter.cli.process import (
    RawProcessResult,
    base_env,
    decode_line,
    run_raw,
    strip_ansi,
)
from m7a_adapter.cli.runner import RunTarget, _judge, _last_record, run_target


def _record(**overrides) -> dict:
    payload = {
        "run_id": "20261210-120000-abc123",
        "status": "success",
        "reason": None,
        "error": None,
        "exit_code": 0,
        "task": "main",
        "account": None,
        "started_at": "2026-12-10T12:00:00+08:00",
        "ended_at": "2026-12-10T12:10:00+08:00",
    }
    payload.update(overrides)
    return payload


def _raw(stdout: str = "", stderr: str = "", rc: int = 0, **kw) -> RawProcessResult:
    return RawProcessResult(returncode=rc, stdout=stdout, stderr=stderr, **kw)


def test_task_target_always_pins_non_interactive_and_after_finish() -> None:
    args = RunTarget(kind="Task", task="routine", account="all").cli_args()
    assert args[0] == "routine"
    assert "--after-finish" in args and args[args.index("--after-finish") + 1] == "None"
    assert "--non-interactive" in args
    assert "--json" in args
    assert args[args.index("--account") + 1] == "all"
    # 绝不带 --force：同一安装不允许并发调度。
    assert "--force" not in args


def test_workflow_target_never_passes_account() -> None:
    args = RunTarget(kind="Workflow", workflow="每日", account="all").cli_args()
    assert args[:2] == ["--workflow-name", "每日"]
    assert "--account" not in args  # 上游流程不支持按账号轮流


def test_target_validation_rejects_empty_selection() -> None:
    with pytest.raises(M7ACliError):
        RunTarget(kind="Workflow", workflow="  ").validate()
    with pytest.raises(M7ACliError):
        RunTarget(kind="Task", task="").validate()


def test_last_record_reads_final_json_line_only() -> None:
    text = "\n".join(
        [
            "2026-12-10 INFO 开始运行",
            '{"not": "a run record"}',
            json.dumps(_record(), ensure_ascii=True),
        ]
    )
    record = _last_record(text)
    assert record is not None and record["run_id"].startswith("20261210")


def test_judge_success_requires_zero_exit_and_success_status() -> None:
    result = _judge(
        _raw("x\n" + json.dumps(_record())), _record(), stop_requested=False
    )
    assert result.success is True
    assert result.message == "执行完成"


def test_judge_zero_exit_without_record_is_not_success() -> None:
    result = _judge(_raw("日志但没有记录"), None, stop_requested=False)
    assert result.success is False
    assert "没有返回运行记录" in result.message


def test_judge_zero_exit_with_non_success_status_is_not_success() -> None:
    record = _record(status="blocked", reason="busy")
    result = _judge(_raw(json.dumps(record)), record, stop_requested=False)
    assert result.success is False
    assert "blocked" in result.message


@pytest.mark.parametrize(
    ("rc", "expected"),
    [
        (EXIT_FAILED, "任务失败"),
        (EXIT_BUSY, "已有任务在运行"),
        (EXIT_FIRST_RUN_REQUIRED, "首次使用"),
        (EXIT_ELEVATION_FAILED, "管理员权限"),
        (EXIT_STOPPED, "停止"),
    ],
)
def test_judge_nonzero_exit_never_succeeds(rc: int, expected: str) -> None:
    result = _judge(_raw("", "错误", rc=rc), None, stop_requested=False)
    assert result.success is False
    assert expected in result.message


def test_judge_prefers_record_error_text() -> None:
    record = _record(status="failed", error="游戏未启动")
    result = _judge(
        _raw(json.dumps(record), rc=EXIT_FAILED), record, stop_requested=False
    )
    assert result.success is False
    assert "游戏未启动" in result.message


def test_judge_marks_user_stop_and_timeout_distinctly() -> None:
    stopped = _judge(
        _raw(
            json.dumps(_record(status="stopped")), rc=EXIT_STOPPED, stop_requested=True
        ),
        _record(status="stopped"),
        stop_requested=True,
    )
    assert stopped.stopped is True and stopped.success is False
    timeout = _judge(_raw("", timed_out=True), None, stop_requested=False)
    assert timeout.timed_out is True and "超时" in timeout.message
    stop_unconfirmed = _judge(_raw("", timed_out=True), None, stop_requested=True)
    assert "未在期限内确认退出" in stop_unconfirmed.message


def test_retryable_exit_codes() -> None:
    assert is_retryable_exit(EXIT_FAILED) is True
    assert is_retryable_exit(EXIT_BUSY) is True
    for code in (
        EXIT_USAGE,
        EXIT_FIRST_RUN_REQUIRED,
        EXIT_ELEVATION_FAILED,
        EXIT_STOPPED,
    ):
        assert is_retryable_exit(code) is False
    assert "参数错误" in exit_reason(EXIT_USAGE)


def test_decode_line_prefers_utf8_then_gbk() -> None:
    text = "三月七运行完成"
    assert decode_line(text.encode("utf-8")) == text
    assert decode_line(text.encode("gbk")) == text


def test_decode_line_strips_ansi_and_carriage_returns() -> None:
    raw = "\x1b[32m成功\x1b[0m\r".encode()
    assert decode_line(raw) == "成功"
    assert strip_ansi("\x1b]0;标题\x07普通文本") == "普通文本"


def test_base_env_pins_python_utf8_without_touching_march7th_vars(
    monkeypatch,
) -> None:
    monkeypatch.setenv("MARCH7TH_GUI_STARTED", "true")
    env = base_env()
    assert env["PYTHONUTF8"] == "1"
    assert env["PYTHONIOENCODING"] == "utf-8"
    # 不替用户改写三月七自己的环境变量，只继承。
    assert env["MARCH7TH_GUI_STARTED"] == "true"


@pytest.mark.asyncio
async def test_run_raw_streams_lines_and_returns_exit_code(tmp_path: Path) -> None:
    script = tmp_path / "fake.py"
    script.write_text(
        'print("开始")\nprint("完成", file=__import__("sys").stderr)\nraise SystemExit(0)\n',
        encoding="utf-8",
    )
    lines: list[str] = []

    def on_line(line: str) -> None:
        lines.append(line)

    result = await run_raw(
        Path(sys.executable),
        [str(script)],
        cwd=tmp_path,
        env=base_env(),
        timeout=30,
        on_line=on_line,
    )
    assert result.returncode == 0
    assert result.timed_out is False
    assert "开始" in "\n".join(lines)
    assert "完成" in result.stderr


@pytest.mark.asyncio
async def test_run_raw_timeout_terminates_and_flags(tmp_path: Path) -> None:
    script = tmp_path / "sleepy.py"
    script.write_text(
        "import time\nprint('start', flush=True)\ntime.sleep(30)\n", encoding="utf-8"
    )
    result = await run_raw(
        Path(sys.executable),
        [str(script)],
        cwd=tmp_path,
        env=base_env(),
        timeout=1.0,
    )
    assert result.timed_out is True
    assert result.returncode != 0


@pytest.mark.asyncio
async def test_run_target_reports_success_record(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")
    record = _record()

    async def fake_run_raw(executable, args, **kwargs):
        assert args[0] == "main"
        return _raw(json.dumps(record))

    monkeypatch.setattr("m7a_adapter.cli.runner.run_raw", fake_run_raw)
    result = await run_target(
        root, RunTarget(kind="Task", task="main"), timeout_seconds=60
    )
    assert result.success is True
    assert result.run_id == record["run_id"]


@pytest.mark.asyncio
async def test_run_target_requires_agent_cli(tmp_path: Path) -> None:
    with pytest.raises(Exception) as error:
        await run_target(
            tmp_path, RunTarget(kind="Task", task="main"), timeout_seconds=5
        )
    assert "m7a.exe" in str(error.value)


async def _short_lived_child(tmp_path: Path, *, seconds: float = 30) -> Path:
    """一个真实子进程：读一小段 stdin 后睡住，用于验证停止/取消/超时。"""

    script = tmp_path / "fake_m7a.py"
    script.write_text(
        "import sys, time\n"
        "print('任务开始', flush=True)\n"
        f"time.sleep({seconds})\n"
        "print('任务结束', flush=True)\n",
        encoding="utf-8",
    )
    return script


@pytest.mark.asyncio
async def test_run_raw_stop_event_requests_stop_then_kills_on_deadline(
    tmp_path: Path,
) -> None:
    """停止事件必须触发一次上游停止请求；上游不退出则在宽限后按树终止。"""

    script = await _short_lived_child(tmp_path)
    stop_event = asyncio.Event()
    stop_calls: list[int] = []

    async def noop_stop() -> None:
        stop_calls.append(1)

    stop_event.set()

    result = await run_raw(
        Path(sys.executable),
        [str(script)],
        cwd=tmp_path,
        env=base_env(),
        timeout=60,
        stop_event=stop_event,
        on_stop_requested=noop_stop,
        stop_grace=1.0,
    )
    assert stop_calls == [1]
    assert result.stop_requested is True
    assert result.timed_out is True
    assert result.returncode != 0


@pytest.mark.asyncio
async def test_run_raw_cancellation_stops_child_and_propagates(tmp_path: Path) -> None:
    """宿主取消（停止任务/停用插件）必须终止子进程，而不是留下孤儿。"""

    script = await _short_lived_child(tmp_path, seconds=60)
    requested: list[int] = []

    async def on_stop() -> None:
        requested.append(1)

    task = asyncio.create_task(
        run_raw(
            Path(sys.executable),
            [str(script)],
            cwd=tmp_path,
            env=base_env(),
            timeout=120,
            on_stop_requested=on_stop,
            cancel_stop_budget=2.0,
        )
    )
    await asyncio.sleep(1.5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert requested == [1]


@pytest.mark.asyncio
async def test_run_raw_cancel_during_stop_lookup_still_sends_command(
    tmp_path: Path,
) -> None:
    """取消正好打断「查运行编号」时，停止命令仍必须真正发出。

    真实路径里 ``request_stop`` 先查 ``--status`` 拿编号，再发 ``--control stop``；
    取消耗时只能中断查编号这一步。若把「开始请求停止」误当成「命令已发出」，
    取消清理会直接跳过停止命令，只把手头的进程杀掉，上游管理员进程继续驱动游戏。
    """

    script = await _short_lived_child(tmp_path, seconds=60)
    lookup_started = asyncio.Event()
    sent: list[str] = []

    async def on_stop() -> None:
        lookup_started.set()
        await asyncio.sleep(0.4)  # 模拟查询 --status 的往返
        sent.append("stop")

    task = asyncio.create_task(
        run_raw(
            Path(sys.executable),
            [str(script)],
            cwd=tmp_path,
            env=base_env(),
            # 超时先触发停止请求（正在查编号）；随后宿主取消打断这次查询。
            timeout=0.3,
            on_stop_requested=on_stop,
            stop_grace=1.0,
            cancel_stop_budget=1.5,
        )
    )
    await asyncio.wait_for(lookup_started.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    # 第一次调用被取消，没来得及发；取消清理必须用原始回调重试并发出命令。
    assert sent == ["stop"]


@pytest.mark.asyncio
async def test_run_raw_cancel_retries_when_stop_reports_not_sent(
    tmp_path: Path,
) -> None:
    """回调返回 False 表示命令没发出（例如没查到运行编号）：取消时仍要重试。"""

    script = await _short_lived_child(tmp_path, seconds=60)
    calls: list[int] = []
    first_call = asyncio.Event()

    async def on_stop() -> bool:
        calls.append(1)
        if len(calls) == 1:
            first_call.set()
            # 模拟 request_stop 查不到 active_run：返回 False，命令未发出。
            return False
        return True

    task = asyncio.create_task(
        run_raw(
            Path(sys.executable),
            [str(script)],
            cwd=tmp_path,
            env=base_env(),
            timeout=0.3,  # 超时触发第一次停止请求（返回 False）
            on_stop_requested=on_stop,
            stop_grace=1.0,
            cancel_stop_budget=1.5,
        )
    )
    await asyncio.wait_for(first_call.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    # 第一次明确没发出；取消清理必须用原始回调再试一次。
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_run_raw_cancel_waits_for_graceful_exit_after_stop_ack(
    tmp_path: Path,
) -> None:
    """停止回执只表示收到指令：进程须在宽限内自行退出，不能被立刻强杀。"""

    script = tmp_path / "graceful_child.py"
    stop_marker = tmp_path / "stop.marker"
    exit_marker = tmp_path / "exit.marker"
    script.write_text(
        "import sys, time\n"
        "from pathlib import Path\n"
        "stop = Path(sys.argv[1]); done = Path(sys.argv[2])\n"
        "while not stop.exists():\n"
        "    time.sleep(0.05)\n"
        "time.sleep(0.5)  # 模拟上游收到停止后还要收尾\n"
        "done.write_text('ok', encoding='utf-8')\n",
        encoding="utf-8",
    )

    async def on_stop() -> None:
        # 立刻回执（与上游 --control stop 拿到 ACK 即返回一致）。
        stop_marker.write_text("stop", encoding="utf-8")

    task = asyncio.create_task(
        run_raw(
            Path(sys.executable),
            [str(script), str(stop_marker), str(exit_marker)],
            cwd=tmp_path,
            env=base_env(),
            timeout=120,
            on_stop_requested=on_stop,
            cancel_stop_budget=8.0,
        )
    )
    await asyncio.sleep(1.0)  # 子进程已启动并进入轮询
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    # 宽限内自己退出并写完标记；说明没有被一到回执就终止进程树。
    assert exit_marker.read_text(encoding="utf-8") == "ok"


@pytest.mark.asyncio
async def test_run_raw_cancel_while_stop_in_flight_is_not_resent(
    tmp_path: Path,
) -> None:
    """A 已收到停止、回执未返时取消：共用同一个停止任务，不另发一次。

    另发一次会重新查询锁持有者；A 若已退出、B 刚接锁，第二次就会停掉 B。
    """

    script = await _short_lived_child(tmp_path, seconds=60)
    calls: list[int] = []
    first_call = asyncio.Event()

    async def on_stop() -> bool:
        calls.append(1)
        first_call.set()
        await asyncio.sleep(0.6)  # 上游已受理，回执尚未返回
        return True

    task = asyncio.create_task(
        run_raw(
            Path(sys.executable),
            [str(script)],
            cwd=tmp_path,
            env=base_env(),
            timeout=0.3,  # 超时触发停止，停在等待回执
            on_stop_requested=on_stop,
            stop_grace=1.0,
            cancel_stop_budget=3.0,
        )
    )
    await asyncio.wait_for(first_call.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls == [1]


@pytest.mark.asyncio
async def test_request_stop_without_launch_id_sends_nothing(
    tmp_path: Path, monkeypatch
) -> None:
    """没拿到本次启动编号时不发停止指令，也不拿当前持锁者兜底。"""

    from m7a_adapter.cli import runner

    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")

    async def no_stop(_executable, _args, **_kwargs):
        raise AssertionError("不应发出停止指令")

    monkeypatch.setattr(runner, "run_raw", no_stop)
    assert await runner.request_stop(root, "") is False


@pytest.mark.asyncio
async def test_request_stop_targets_given_run_only(tmp_path: Path, monkeypatch) -> None:
    """停止只发给传入的编号；重试同一编号，不重查持锁者。"""

    from m7a_adapter.cli import runner

    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")
    sent: list[list[str]] = []

    async def fake_run_raw(_executable, args, **_kwargs):
        sent.append(list(args))
        return _raw(rc=1)  # 回执失败，需要补发

    monkeypatch.setattr(runner, "run_raw", fake_run_raw)
    assert await runner.request_stop(root, "20261212-101010-abcd") is False
    assert await runner.request_stop(root, "20261212-101010-abcd") is False
    assert sent == [
        ["--control", "20261212-101010-abcd", "stop"],
        ["--control", "20261212-101010-abcd", "stop"],
    ]


@pytest.mark.asyncio
async def test_run_target_captures_launch_id_and_stops_it(
    tmp_path: Path, monkeypatch
) -> None:
    """停止目标取自本次启动打印的编号，而不是查询到的当前持锁者。"""

    from m7a_adapter.cli import runner

    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")
    stopped: list[str] = []

    async def fake_request_stop(_root, run_id):
        stopped.append(run_id)
        return True

    async def fake_run_raw(_executable, _args, **kwargs):
        # 上游入口先打印编号（A），再触发一次停止请求。
        await kwargs["on_line"](
            "[m7a] 运行任务需要管理员权限，请在 UAC 弹窗中选择「是」。"
            "运行编号 20261212-101010-abcd"
        )
        await kwargs["on_stop_requested"]()
        return _raw(rc=0)

    async def still_running(_root, run_id):
        return False

    monkeypatch.setattr(runner, "request_stop", fake_request_stop)
    monkeypatch.setattr(runner, "run_raw", fake_run_raw)
    monkeypatch.setattr(runner, "_run_still_running", still_running)
    seen: list[str] = []
    await run_target(
        root,
        RunTarget(kind="Task", task="routine"),
        timeout_seconds=60,
        on_run_id=seen.append,
    )
    assert seen == ["20261212-101010-abcd"]
    assert stopped == ["20261212-101010-abcd"]


@pytest.mark.asyncio
async def test_run_target_never_stops_another_runs_lock_holder(
    tmp_path: Path, monkeypatch
) -> None:
    """A 已释放锁、B 刚接锁、MAS 尚未收到 A 结果时取消：不向 B 发停。

    这是真实时序：上游写下 A 的结果后会先释放锁，再输出结果并退出；另一个
    独立启动的 B 可能在这窗口里接锁。停止必须针对本次启动的 A。
    """

    from m7a_adapter.cli import runner

    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")
    stopped: list[str] = []

    async def fake_request_stop(_root, run_id):
        stopped.append(run_id)
        return True

    async def fake_run_raw(_executable, _args, **kwargs):
        # A 打印本次运行编号。
        await kwargs["on_line"](
            "[m7a] 运行任务需要管理员权限，请在 UAC 弹窗中选择「是」。"
            "运行编号 20261212-101010-aaaa"
        )
        # 此刻 B 已经接锁：查询到的持锁者是 B。
        # 入口还没返回 A 的结果，宿主就要停止。
        await kwargs["on_stop_requested"]()
        return _raw("", rc=0, stop_requested=True)

    async def still_running(_root, run_id):
        return run_id == "20261212-101010-aaaa"

    monkeypatch.setattr(runner, "request_stop", fake_request_stop)
    monkeypatch.setattr(runner, "run_raw", fake_run_raw)
    monkeypatch.setattr(runner, "_run_still_running", still_running)

    result = await run_target(
        root,
        RunTarget(kind="Task", task="routine"),
        timeout_seconds=60,
        stop_event=asyncio.Event(),
    )

    # 只停 A（本次启动），从不停 B（当时持锁者）。
    assert stopped == ["20261212-101010-aaaa"]
    assert result.stopped is False
    assert result.stop_unconfirmed is True


@pytest.mark.asyncio
async def test_run_target_admin_direct_stops_own_run_by_process_identity(
    tmp_path: Path, monkeypatch
) -> None:
    """已是管理员时上游不打印编号：用本次子进程 PID + 创建时间核对后取号再停。"""

    from m7a_adapter.cli import runner

    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")
    stopped: list[str] = []
    seen: list[str] = []

    async def fake_request_stop(_root, run_id):
        stopped.append(run_id)
        return True

    class FakeProcess:
        def __init__(self, pid: int) -> None:
            self.pid = pid

        def create_time(self) -> float:
            return 111.0

    class FakePsutil:
        Process = FakeProcess

    async def fake_status(_root):
        # 锁持有者正是本次子进程：PID 与创建时间都一致。
        return UpstreamStatus(
            active_run={
                "run_id": "20261212-101010-bbbb",
                "pid": 4242,
                "pid_create_time": 111.0,
            }
        )

    async def fake_run_raw(_executable, _args, **kwargs):
        kwargs["on_process_started"](4242)
        # 直启模式没有启动输出里的编号。
        stopped_id = await kwargs["on_stop_requested"]()
        assert stopped_id is True
        return _raw("", rc=0, stop_requested=True)

    async def still_running(_root, run_id):
        return False

    monkeypatch.setitem(sys.modules, "psutil", FakePsutil)
    monkeypatch.setattr(runner, "request_stop", fake_request_stop)
    monkeypatch.setattr(runner, "run_raw", fake_run_raw)
    monkeypatch.setattr(
        runner,
        "probe",
        type(
            "P",
            (),
            {
                "status_fresh": staticmethod(fake_status),
                "invalidate": staticmethod(lambda *_a: None),
            },
        ),
    )
    monkeypatch.setattr(runner, "_run_still_running", still_running)

    await run_target(
        root,
        RunTarget(kind="Task", task="routine"),
        timeout_seconds=60,
        on_run_id=seen.append,
    )
    assert stopped == ["20261212-101010-bbbb"]
    # 结算也能拿到同一编号。
    assert seen == ["20261212-101010-bbbb"]


@pytest.mark.asyncio
async def test_run_target_admin_direct_never_stops_foreign_lock(
    tmp_path: Path, monkeypatch
) -> None:
    """直启时锁属于别的进程（PID 不同）：确认不了归属就不发停止指令。"""

    from m7a_adapter.cli import runner

    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")
    stops: list[str] = []

    async def fake_request_stop(_root, run_id):
        stops.append(run_id)
        return True

    class FakeProcess:
        def __init__(self, pid: int) -> None:
            self.pid = pid

        def create_time(self) -> float:
            return 222.0

    async def foreign_status(_root):
        # 锁持有者是另一个进程（B）。
        return UpstreamStatus(
            active_run={"run_id": "run-B", "pid": 9999, "pid_create_time": 222.0}
        )

    async def fake_run_raw(_executable, _args, **kwargs):
        kwargs["on_process_started"](4242)
        assert await kwargs["on_stop_requested"]() is False
        return _raw("", rc=0, timed_out=True)

    monkeypatch.setitem(sys.modules, "psutil", type("P", (), {"Process": FakeProcess}))
    monkeypatch.setattr(runner, "request_stop", fake_request_stop)
    monkeypatch.setattr(runner, "run_raw", fake_run_raw)
    monkeypatch.setattr(
        runner,
        "probe",
        type(
            "P",
            (),
            {
                "status_fresh": staticmethod(foreign_status),
                "invalidate": staticmethod(lambda *_a: None),
            },
        ),
    )
    monkeypatch.setattr(runner, "STOP_LOOKUP_ATTEMPTS", 1)

    await run_target(root, RunTarget(kind="Task", task="routine"), timeout_seconds=60)
    assert stops == []


@pytest.mark.asyncio
async def test_run_target_admin_direct_retries_until_own_lock_appears(
    tmp_path: Path, monkeypatch
) -> None:
    """直启取号失败不能缓存成永久结论：锁稍后出现时下一轮必须认出来。

    上游先写运行记录、后取运行锁，冷启动时存在「进程已起、锁还没有」的窗口。
    第一次认号失败后，停止派发重试必须重新查询，否则停止永远送不到。
    """

    from m7a_adapter.cli import runner

    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")
    stopped: list[str] = []
    probes: list[int] = []

    async def fake_request_stop(_root, run_id):
        stopped.append(run_id)
        return True

    class FakeProcess:
        def __init__(self, pid: int) -> None:
            self.pid = pid

        def create_time(self) -> float:
            return 111.0

    async def fake_status(_root):
        probes.append(1)
        if len(probes) < 2:
            return UpstreamStatus(active_run={})  # 锁还没写盘
        # 锁出现，且持有者正是本次子进程。
        return UpstreamStatus(
            active_run={
                "run_id": "20261212-101010-bbbb",
                "pid": 4242,
                "pid_create_time": 111.0,
            }
        )

    async def fake_run_raw(_executable, _args, **kwargs):
        kwargs["on_process_started"](4242)
        # 第一次：锁还没写盘，认号失败。
        assert await kwargs["on_stop_requested"]() is False
        # 重试：必须重新查询，锁出现后认出本次运行并发停止。
        assert await kwargs["on_stop_requested"]() is True
        assert len(probes) >= 2
        return _raw("", rc=0, stop_requested=True)

    async def still_running(_root, _run_id):
        return False

    monkeypatch.setitem(sys.modules, "psutil", type("P", (), {"Process": FakeProcess}))
    monkeypatch.setattr(runner, "request_stop", fake_request_stop)
    monkeypatch.setattr(runner, "run_raw", fake_run_raw)
    monkeypatch.setattr(runner, "STOP_LOOKUP_ATTEMPTS", 1)
    monkeypatch.setattr(runner, "STOP_LOOKUP_DELAY_SECONDS", 0)
    monkeypatch.setattr(
        runner,
        "probe",
        type(
            "P",
            (),
            {
                "status_fresh": staticmethod(fake_status),
                "invalidate": staticmethod(lambda *_a: None),
            },
        ),
    )
    monkeypatch.setattr(runner, "_run_still_running", still_running)

    await run_target(root, RunTarget(kind="Task", task="routine"), timeout_seconds=60)
    assert stopped == ["20261212-101010-bbbb"]


@pytest.mark.asyncio
async def test_run_target_admin_direct_prefers_launch_id_over_identity(
    tmp_path: Path, monkeypatch
) -> None:
    """直启认号失败后，启动输出稍后打印出编号时仍优先用编号发停止。"""

    from m7a_adapter.cli import runner

    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")
    stopped: list[str] = []

    async def fake_request_stop(_root, run_id):
        stopped.append(run_id)
        return True

    class FakeProcess:
        def __init__(self, pid: int) -> None:
            self.pid = pid

        def create_time(self) -> float:
            return 111.0

    async def fake_status(_root):
        return UpstreamStatus(active_run={})  # 锁迟迟没写盘

    async def fake_run_raw(_executable, _args, **kwargs):
        kwargs["on_process_started"](4242)
        assert await kwargs["on_stop_requested"]() is False
        # 启动输出稍后打印出编号：仍优先用编号发停止。
        await kwargs["on_line"](
            "[m7a] 运行任务需要管理员权限，请在 UAC 弹窗中选择「是」。"
            "运行编号 20261212-101010-abcd"
        )
        assert await kwargs["on_stop_requested"]() is True
        return _raw("", rc=0, stop_requested=True)

    async def still_running(_root, _run_id):
        return False

    monkeypatch.setitem(sys.modules, "psutil", type("P", (), {"Process": FakeProcess}))
    monkeypatch.setattr(runner, "request_stop", fake_request_stop)
    monkeypatch.setattr(runner, "run_raw", fake_run_raw)
    monkeypatch.setattr(runner, "STOP_LOOKUP_ATTEMPTS", 1)
    monkeypatch.setattr(runner, "STOP_LOOKUP_DELAY_SECONDS", 0)
    monkeypatch.setattr(
        runner,
        "probe",
        type(
            "P",
            (),
            {
                "status_fresh": staticmethod(fake_status),
                "invalidate": staticmethod(lambda *_a: None),
            },
        ),
    )
    monkeypatch.setattr(runner, "_run_still_running", still_running)

    await run_target(root, RunTarget(kind="Task", task="routine"), timeout_seconds=60)
    assert stopped == ["20261212-101010-abcd"]


@pytest.mark.asyncio
async def test_dispatch_stop_checks_deadline_before_each_command() -> None:
    """停止派发必须先判截止时间：卡住的命令不能吃进整个宽限后还再起一条。"""

    from m7a_adapter.cli.process import _dispatch_stop

    class FakeProcess:
        returncode = None

    calls = {"n": 0}

    async def slow_stop() -> bool:
        calls["n"] += 1
        # 单次命令本身就超过剩余的宽限。
        await asyncio.sleep(0.2)
        return False

    loop = asyncio.get_running_loop()
    started = loop.time()
    sent = await _dispatch_stop(
        slow_stop, process=FakeProcess(), deadline=started + 0.05
    )

    assert sent is False
    assert calls["n"] == 1, "已过截止时间后不得再发起新命令"


@pytest.mark.asyncio
async def test_dispatch_stop_scales_retry_window_on_short_budget() -> None:
    """短宽限下尾部按比例缩放：1 秒宽限仍应重试多次，而不是被固定 8 秒尾部吃掉。"""

    from m7a_adapter.cli.process import _dispatch_stop

    class FakeProcess:
        returncode = None

    calls = {"n": 0}

    async def flaky_stop() -> bool:
        calls["n"] += 1
        return calls["n"] >= 3

    loop = asyncio.get_running_loop()
    started = loop.time()
    sent = await _dispatch_stop(
        flaky_stop, process=FakeProcess(), deadline=started + 1.0
    )

    assert sent is True
    assert calls["n"] == 3
    assert loop.time() - started < 1.0


@pytest.mark.asyncio
async def test_dispatch_stop_does_not_run_when_budget_is_zero() -> None:
    """预算已耗尽时不派发：由调用方直接进入进程回收。"""

    from m7a_adapter.cli.process import _dispatch_stop

    class FakeProcess:
        returncode = None

    async def never_called() -> bool:
        raise AssertionError("预算为 0 时不应再派发停止指令")

    loop = asyncio.get_running_loop()
    sent = await _dispatch_stop(
        never_called, process=FakeProcess(), deadline=loop.time()
    )

    assert sent is False


@pytest.mark.asyncio
async def test_run_raw_stop_dispatch_timeout_is_cancelled_and_drained(
    tmp_path: Path,
) -> None:
    """停止派发卡住时，run_raw 必须在宽限期到点取消它并等它收尾后继续超时收尾。"""

    script = await _short_lived_child(tmp_path, seconds=60)
    cleaned = asyncio.Event()

    async def hanging_stop() -> bool:
        try:
            await asyncio.sleep(3600)
            return True
        except asyncio.CancelledError:
            # 模拟命令自身的取消清理：必须做完才允许返回。
            await asyncio.sleep(0.05)
            cleaned.set()
            raise

    started = asyncio.get_running_loop().time()
    result = await run_raw(
        Path(sys.executable),
        [str(script)],
        cwd=tmp_path,
        env=base_env(),
        timeout=0.3,
        on_stop_requested=hanging_stop,
        stop_grace=0.5,
        cancel_stop_budget=1.0,
    )

    assert result.timed_out is True
    assert result.stop_requested is True
    assert cleaned.is_set(), "卡住的停止派发必须被取消并收尾"
    # 总时长有界：超时 + 宽限 + 收尾，不会等满那条 3600 秒的命令。
    assert asyncio.get_running_loop().time() - started < 10


@pytest.mark.asyncio
async def test_await_stop_drains_cancelled_dispatch() -> None:
    """限时等待到期后必须等被取消的派发收尾，不能留游离任务。"""

    from m7a_adapter.cli.process import _await_stop

    cleaned = asyncio.Event()

    async def stuck() -> bool:
        try:
            await asyncio.sleep(3600)
            return False
        except asyncio.CancelledError:
            # 模拟内部取消清理：必须在返回前做完。
            await asyncio.sleep(0.05)
            cleaned.set()
            raise

    loop = asyncio.get_running_loop()
    task = asyncio.ensure_future(stuck())
    result = await _await_stop(task, loop.time() + 0.05)

    assert result is None
    assert task.done()
    assert cleaned.is_set(), "被取消的派发必须收尾完毕才返回"


@pytest.mark.asyncio
async def test_run_target_stop_retries_reuse_launch_id_until_accepted(
    tmp_path: Path, monkeypatch
) -> None:
    """运行记录写盘前点停：重试必须沿用启动编号，不重新取号。"""

    from m7a_adapter.cli import runner

    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")
    attempts: list[str] = []
    seen: list[str] = []

    async def fake_request_stop(_root, run_id):
        attempts.append(run_id)
        return len(attempts) >= 3  # 前两次：运行记录还没写盘

    async def fake_run_raw(_executable, _args, **kwargs):
        await kwargs["on_line"](
            "[m7a] 运行任务需要管理员权限，请在 UAC 弹窗中选择「是」。"
            "运行编号 20261212-101010-abcd"
        )
        assert await kwargs["on_stop_requested"]() is False
        assert await kwargs["on_stop_requested"]() is False
        assert await kwargs["on_stop_requested"]() is True
        return _raw("", rc=0, stop_requested=True)

    async def still_running(_root, _run_id):
        return False

    monkeypatch.setattr(runner, "request_stop", fake_request_stop)
    monkeypatch.setattr(runner, "run_raw", fake_run_raw)
    monkeypatch.setattr(runner, "_run_still_running", still_running)

    await run_target(
        root,
        RunTarget(kind="Task", task="routine"),
        timeout_seconds=60,
        on_run_id=seen.append,
    )
    assert attempts == ["20261212-101010-abcd"] * 3
    assert seen == ["20261212-101010-abcd"]


@pytest.mark.asyncio
async def test_run_target_forwards_same_grace_to_cancel_cleanup(
    tmp_path: Path, monkeypatch
) -> None:
    """宿主取消的宽限必须与普通停止一致，否则收尾会提前杀进程树。"""

    from m7a_adapter.cli import runner

    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")
    captured: dict = {}

    async def fake_run_raw(executable, args, **kwargs):
        captured.update(kwargs)
        return _raw(json.dumps(_record(status="success")), rc=0)

    async def not_running(_root, _run_id):
        return False

    monkeypatch.setattr(runner, "_run_still_running", not_running)
    monkeypatch.setattr(runner, "run_raw", fake_run_raw)
    result = await run_target(
        root, RunTarget(kind="Task", task="routine"), timeout_seconds=60
    )

    assert result.success is True
    assert captured["stop_grace"] == runner.STOP_GRACE_SECONDS
    assert captured["cancel_stop_budget"] == runner.STOP_GRACE_SECONDS


@pytest.mark.asyncio
async def test_run_target_stop_reports_cancelled_after_verified_exit(
    tmp_path: Path, monkeypatch
) -> None:
    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")

    async def fake_run_raw(executable, args, **kwargs):
        # 直接返回「已请求停止且上游已退出」，不假装调用回调。
        return _raw(
            json.dumps(_record(status="stopped")),
            rc=EXIT_STOPPED,
            stop_requested=True,
        )

    async def not_running(_root, _run_id):
        return False

    monkeypatch.setattr("m7a_adapter.cli.runner._run_still_running", not_running)
    monkeypatch.setattr("m7a_adapter.cli.runner.run_raw", fake_run_raw)
    result = await run_target(
        root,
        RunTarget(kind="Task", task="routine"),
        timeout_seconds=60,
        stop_event=asyncio.Event(),
    )
    assert result.stopped is True
    assert result.success is False
    assert "已停止" in result.message


@pytest.mark.asyncio
async def test_stop_requested_but_upstream_still_running_is_not_success(
    tmp_path: Path, monkeypatch
) -> None:
    """入口进程退出但上游任务仍在跑时，必须如实报告失败，不能谎称已停止。"""

    root = tmp_path / "m7a"
    root.mkdir()
    (root / "m7a.exe").write_text("placeholder", encoding="utf-8")

    async def fake_run_raw(executable, args, **kwargs):
        await kwargs["on_line"](
            "[m7a] 运行任务需要管理员权限，请在 UAC 弹窗中选择「是」。"
            "运行编号 20261210-120000-abcd"
        )
        return _raw("", rc=0, stop_requested=True, timed_out=True)

    async def still_running(_root, run_id):
        return run_id == "20261210-120000-abcd"

    monkeypatch.setattr("m7a_adapter.cli.runner.run_raw", fake_run_raw)
    monkeypatch.setattr("m7a_adapter.cli.runner._run_still_running", still_running)
    result = await run_target(
        root,
        RunTarget(kind="Task", task="main"),
        timeout_seconds=60,
        stop_event=asyncio.Event(),
    )
    assert result.success is False
    assert result.stopped is False
    assert "仍在运行" in result.message


@pytest.mark.asyncio
async def test_run_raw_cancel_retries_stop_until_run_record_ready(
    tmp_path: Path, monkeypatch
) -> None:
    """打印编号后立即点停：运行记录还没写盘，停止指令被拒后要继续重试。

    上游入口先打印运行编号、再拉起管理员进程，运行记录要等管理员进程启动后
    才写盘。编号刚打印时 ``--control stop`` 会被直接拒绝；只补一次仍可能太早，
    必须在宽限期内沿用同一编号重试。
    """

    script = tmp_path / "late_record.py"
    stop_marker = tmp_path / "stop.marker"
    exit_marker = tmp_path / "exit.marker"
    script.write_text(
        "import sys, time\n"
        "from pathlib import Path\n"
        "stop = Path(sys.argv[1]); done = Path(sys.argv[2])\n"
        "print('[m7a] 运行任务需要管理员权限，请在 UAC 弹窗中选择「是」。"
        "运行编号 20261212-101010-abcd', flush=True)\n"
        "while not stop.exists():\n"
        "    time.sleep(0.02)\n"
        "done.write_text('ok', encoding='utf-8')\n",
        encoding="utf-8",
    )
    monkeypatch.setattr("m7a_adapter.cli.process._STOP_RETRY_SECONDS", 0.02)
    launch_printed = asyncio.Event()
    attempts: list[int] = []

    def on_line(line: str) -> None:
        if "运行编号" in line:
            launch_printed.set()

    async def on_stop() -> bool:
        attempts.append(1)
        if len(attempts) < 3:
            return False  # 运行记录还没写盘，上游拒绝
        stop_marker.write_text("stop", encoding="utf-8")
        return True

    task = asyncio.create_task(
        run_raw(
            Path(sys.executable),
            [str(script), str(stop_marker), str(exit_marker)],
            cwd=tmp_path,
            env=base_env(),
            timeout=120,
            on_line=on_line,
            on_stop_requested=on_stop,
            cancel_stop_budget=5.0,
        )
    )
    await asyncio.wait_for(launch_printed.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(attempts) == 3
    # 受理后上游自行收尾退出：没有被提前杀进程树。
    assert exit_marker.read_text(encoding="utf-8") == "ok"


@pytest.mark.asyncio
async def test_run_raw_stop_retry_gives_up_when_child_exits(
    tmp_path: Path, monkeypatch
) -> None:
    """入口进程已退出就不再重试停止，不能把宽限期耗光。"""

    script = tmp_path / "short.py"
    script.write_text("import time\ntime.sleep(0.4)\n", encoding="utf-8")
    monkeypatch.setattr("m7a_adapter.cli.process._STOP_RETRY_SECONDS", 0.02)
    calls: list[int] = []

    async def on_stop() -> bool:
        calls.append(1)
        return False

    task = asyncio.create_task(
        run_raw(
            Path(sys.executable),
            [str(script)],
            cwd=tmp_path,
            env=base_env(),
            timeout=120,
            on_stop_requested=on_stop,
            cancel_stop_budget=30.0,
        )
    )
    await asyncio.sleep(0.2)
    started = time.monotonic()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert time.monotonic() - started < 5.0
    assert len(calls) >= 2


@pytest.mark.asyncio
async def test_run_raw_cancel_after_auto_timeout_reuses_first_deadline(
    tmp_path: Path, monkeypatch
) -> None:
    """自动超时已派发停止、随后收到宿主取消：不得从取消时刻再补一整段宽限。

    自动超时先建立首次停止的绝对截止时间并耗掉一部分宽限；用户此时点停只
    取消外层等待、保留同一个派发任务。取消清理必须复用首次的绝对截止时间，
    否则从当前时间重算会再加满 ``cancel_stop_budget``，入口进程被多留很久。
    """

    script = tmp_path / "long.py"
    script.write_text("import time\ntime.sleep(120)\n", encoding="utf-8")
    monkeypatch.setattr("m7a_adapter.cli.process._STOP_RETRY_SECONDS", 0.02)
    dispatches: list[int] = []

    async def on_stop() -> bool:
        dispatches.append(1)
        return False  # 始终未被受理：派发重试到首次截止时间

    task = asyncio.create_task(
        run_raw(
            Path(sys.executable),
            [str(script)],
            cwd=tmp_path,
            env=base_env(),
            timeout=0.2,  # 很快自动超时并派发首次停止
            on_stop_requested=on_stop,
            stop_grace=1.5,  # 首次截止 ≈ 启动 + 0.2 + 1.5 秒
            cancel_stop_budget=30.0,  # 若清理重算，会再等满 30 秒
        )
    )
    # 宽限中途取消：首次停止已派发约 0.6 秒，绝对截止只剩约 1 秒。
    await asyncio.sleep(0.8)
    started = time.monotonic()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    # 回收到达在首次绝对截止附近，而不是取消时刻 + 30 秒。
    elapsed = time.monotonic() - started
    assert elapsed < 2.5, f"取消清理重算了宽限：{elapsed:.1f} 秒"
    assert len(dispatches) >= 2


@pytest.mark.asyncio
async def test_run_raw_timeout_asks_upstream_to_stop_before_kill(
    tmp_path: Path,
) -> None:
    script = tmp_path / "slow.py"
    script.write_text(
        "import time\nprint('go', flush=True)\ntime.sleep(30)\n", encoding="utf-8"
    )
    stop_calls: list[int] = []

    async def on_stop() -> None:
        stop_calls.append(1)

    result = await run_raw(
        Path(sys.executable),
        [str(script)],
        cwd=tmp_path,
        env=base_env(),
        timeout=1.0,
        on_stop_requested=on_stop,
        stop_grace=1.0,
    )
    assert result.timed_out is True
    assert stop_calls == [1]  # 超时也先请上游自己收尾，再按进程树终止


@pytest.mark.asyncio
async def test_run_raw_callback_error_terminates_child(tmp_path: Path) -> None:
    """输出回调抛错时也要终止子进程，不能让它继续在后台运行。"""

    script = await _short_lived_child(tmp_path, seconds=60)

    def boom(_line: str) -> None:
        raise RuntimeError("回调失败")

    started = time.monotonic()
    with pytest.raises(RuntimeError, match="回调失败"):
        await run_raw(
            Path(sys.executable),
            [str(script)],
            cwd=tmp_path,
            env=base_env(),
            timeout=30,
            on_line=boom,
        )
    # 回调异常必须立即冒出来并终止子进程，不能等到 30 秒超时。
    assert time.monotonic() - started < 10
