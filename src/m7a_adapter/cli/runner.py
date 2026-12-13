"""用上游 ``m7a.exe`` 运行一个任务或流程，并给出可判定的结果。"""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from auto_mas_core.host.utils import get_logger

from m7a_adapter.cli import probe
from m7a_adapter.cli.errors import (
    EXIT_BUSY,
    EXIT_ELEVATION_FAILED,
    EXIT_FAILED,
    EXIT_FIRST_RUN_REQUIRED,
    EXIT_OK,
    EXIT_STOPPED,
    EXIT_USAGE,
    M7ACliError,
    exit_reason,
)
from m7a_adapter.cli.process import (
    COMMAND_CLEANUP_SECONDS,
    RawProcessResult,
    base_env,
    run_raw,
)
from m7a_adapter.installation.paths import agent_cli

logger = get_logger("三月七运行")

STOP_GRACE_SECONDS = 60.0
CONTROL_TIMEOUT_SECONDS = 30.0
STOP_LOOKUP_ATTEMPTS = 4
STOP_LOOKUP_DELAY_SECONDS = 1.5
TAIL_LINES = 60

_SUCCESS_STATUS = {"success"}

# 上游入口启动时打印 ``[m7a] ... 运行编号 <id>``（提权与免 UAC 两条分支都打印）。
# 这是把「本次 m7a.exe 启动的运行」与当前锁持有者区分开的唯一可靠来源：
# 查询 ``active_run`` 拿到的是当时的持锁者，可能是另一个独立启动的运行。
_LAUNCH_RUN_ID_RE = re.compile(r"^\[m7a\].*运行编号\s*(\d{8}-\d{6}-[0-9a-f]{4})")

#: 进程创建时间的比较容差，与上游 ``is_process_alive`` 的口径一致。
_CREATE_TIME_TOLERANCE = 1.0


@dataclass(frozen=True)
class RunTarget:
    """一次运行要交给上游的目标。"""

    kind: Literal["Task", "Workflow"] = "Task"
    task: str = "main"
    workflow: str = ""
    account: str = ""

    def validate(self) -> None:
        if self.kind == "Workflow":
            if not self.workflow.strip():
                raise M7ACliError("尚未选择三月七流程")
            return
        if not self.task.strip():
            raise M7ACliError("尚未选择三月七任务")
        if self.account and self.account.strip() == "all":
            return

    def describe(self) -> str:
        if self.kind == "Workflow":
            return f"流程「{self.workflow}」"
        label = f"任务「{self.task}」"
        if self.account and self.account != "all":
            label += f"（账号 {self.account}）"
        elif self.account == "all":
            label += "（全部账号轮流）"
        return label

    def cli_args(self) -> list[str]:
        """固定参数：不执行上游「完成后操作」、不等待按键、末行输出运行记录。"""

        common = ["--after-finish", "None", "--non-interactive", "--json"]
        if self.kind == "Workflow":
            return ["--workflow-name", self.workflow.strip(), *common]
        args = [self.task.strip(), *common]
        account = self.account.strip()
        if account:
            args.extend(["--account", account])
        return args


@dataclass
class RunResult:
    """一次运行的用户可见结论。"""

    success: bool
    returncode: int
    run_id: str = ""
    status: str = ""
    reason: str = ""
    error: str = ""
    message: str = ""
    tail: list[str] = field(default_factory=list)
    stopped: bool = False
    timed_out: bool = False
    #: 已请求停止但未能确认上游退出：既不是成功也不是已取消，必须报异常。
    stop_unconfirmed: bool = False
    record: dict[str, Any] = field(default_factory=dict)


def _last_record(text: str) -> dict[str, Any] | None:
    """从 stdout 末尾找出运行记录 JSON；只认对象行，忽略普通日志。"""

    for line in reversed(text.splitlines()):
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            payload = json.loads(line)
        except ValueError:
            continue
        if isinstance(payload, dict) and "run_id" in payload:
            return payload
    return None


def _tail(lines: list[str]) -> list[str]:
    return [line for line in lines if line.strip()][-TAIL_LINES:]


async def _run_still_running(root: Path, run_id: str) -> bool:
    """``run_id`` 对应的工作是否仍在运行；查询失败按「无法确认」处理。

    只认该编号：``active_run`` 可能已经属于另一个刚接锁的运行，不能拿它判断。
    """

    if not run_id:
        return False
    try:
        snapshot = await probe.status_fresh(root)
    except Exception as error:  # noqa: BLE001 - 查询失败时不做额外判断
        logger.warning(f"读取三月七当前运行失败：{error}")
        return False
    active = str((snapshot.active_run or {}).get("run_id") or "")
    if active == run_id:
        return True
    for record in snapshot.recent_runs:
        if str(record.get("run_id") or "") == run_id:
            return str(record.get("status") or "") == "running"
    return False


def _is_own_process(active: dict[str, Any], identity: Mapping[str, object]) -> bool:
    """锁持有者是否就是本次启动的子进程；PID 相同且创建时间一致才算。"""

    pid = identity.get("pid")
    if not pid or active.get("pid") != pid:
        return False
    expected = identity.get("create_time")
    actual = active.get("pid_create_time")
    if expected is None or actual is None:
        # 创建时间缺失时无法排除 PID 复用，宁可不停错任务。
        return False
    try:
        return abs(float(actual) - float(expected)) < _CREATE_TIME_TOLERANCE
    except (TypeError, ValueError):
        return False


async def _resolve_own_run_id(root: Path, identity: Mapping[str, object]) -> str:
    """已提权直启时上游不打印编号：用子进程身份核对锁持有者再取号。

    只接受 PID 与创建时间都对得上的持锁记录；锁属于别的运行就返回空，
    调用方据此不发停止指令。
    """

    if not identity.get("pid"):
        return ""
    for attempt in range(STOP_LOOKUP_ATTEMPTS):
        try:
            snapshot = await probe.status_fresh(root)
        except Exception as error:  # noqa: BLE001 - 查询失败按本次未认出处理
            # 不缓存失败：锁可能还没写盘，下一次派发重查才会撞上。
            logger.warning(f"读取三月七当前运行失败：{error}")
            return ""
        active = snapshot.active_run or {}
        if _is_own_process(active, identity):
            run_id = str(active.get("run_id") or "")
            if run_id:
                return run_id
        if attempt + 1 < STOP_LOOKUP_ATTEMPTS:
            await asyncio.sleep(STOP_LOOKUP_DELAY_SECONDS)
    return ""


async def request_stop(root: Path, run_id: str) -> bool:
    """向 ``run_id`` 发送停止指令；返回是否已发出。

    ``run_id`` 必须是本次 ``m7a.exe`` 启动产生的运行编号，不能是当前锁持有者：
    另一个独立启动的运行可能刚接锁，停它等于停错任务。没有编号就不发指令，
    由调用方在宽限期结束后自行回收进程。
    """

    if not run_id:
        logger.warning("尚未确认本次运行的编号，不向当前持锁者发送停止指令")
        return False
    result = await run_raw(
        agent_cli(root),
        ["--control", run_id, "stop"],
        cwd=root,
        env=base_env(),
        timeout=CONTROL_TIMEOUT_SECONDS,
        # 派发可能被宽限期取消：不给它默认的 25 秒清理预算，否则停止会
        # 越过自己的截止时间。
        cancel_stop_budget=COMMAND_CLEANUP_SECONDS,
    )
    if result.returncode != EXIT_OK:
        # 调用方在宽限期内重试，逐次记录原因；上游写盘前后都会走到这里。
        logger.info(
            f"三月七停止指令未确认（退出码 {result.returncode}）："
            f"{(result.stdout or result.stderr).strip()[:300]}"
        )
        return False
    return True


def _judge(
    raw: RawProcessResult, record: dict[str, Any] | None, *, stop_requested: bool
) -> RunResult:
    """把退出码与运行记录合成为结论。任何不确定都不得判成功。"""

    rc = raw.returncode
    status = str((record or {}).get("status") or "")
    reason = str((record or {}).get("reason") or "")
    error = str((record or {}).get("error") or "")
    run_id = str((record or {}).get("run_id") or "")

    tail = _tail(raw.stdout.splitlines() + raw.stderr.splitlines())
    base = RunResult(
        success=False,
        returncode=rc,
        run_id=run_id,
        status=status,
        reason=reason,
        error=error,
        tail=tail,
        stopped=False,
        timed_out=raw.timed_out and not stop_requested,
        record=dict(record or {}),
    )

    if rc == EXIT_OK and status in _SUCCESS_STATUS and not raw.timed_out:
        base.success = True
        base.message = "执行完成"
        return base
    if raw.timed_out:
        if stop_requested:
            base.message = "已请求停止，但三月七未在期限内确认退出"
            base.stop_unconfirmed = True
        else:
            base.message = "运行超时，已终止三月七进程"
        return base
    if stop_requested:
        # 用户要求停止且上游已退出：无论退出码是 6 还是被终止，都按「已取消」收尾，
        # 不能记成任务失败。
        base.stopped = True
        base.message = "已停止"
        return base
    if rc == EXIT_OK and record is None:
        # 旧版或异常路径没有运行记录：不能凭退出码判成功。
        base.message = "三月七退出码为 0，但没有返回运行记录，无法确认任务成功"
        return base
    if rc == EXIT_OK and status and status not in _SUCCESS_STATUS:
        base.message = f"三月七运行状态为「{status}」，未判定为成功"
        return base
    if rc == EXIT_STOPPED:
        # 上游自己报告被停止（用户停止或上游内部停止），都按「已取消」收尾。
        base.stopped = True
        base.message = "已停止"
        return base
    if rc == EXIT_BUSY:
        base.message = exit_reason(rc)
        return base
    if rc == EXIT_FIRST_RUN_REQUIRED:
        base.message = exit_reason(rc)
        return base
    if rc == EXIT_ELEVATION_FAILED:
        base.message = exit_reason(rc)
        return base
    detail = error or (tail[-1] if tail else "")
    reason_text = exit_reason(rc) if rc in (EXIT_FAILED, EXIT_USAGE) else ""
    if detail:
        base.message = (
            f"{reason_text}（退出码 {rc}）：{detail}"
            if reason_text
            else f"执行失败（退出码 {rc}）：{detail}"
        )
    else:
        base.message = (
            f"{reason_text}（退出码 {rc}）"
            if reason_text
            else f"执行失败（退出码 {rc}）"
        )
    return base


async def run_target(
    root: Path | str,
    target: RunTarget,
    *,
    timeout_seconds: float,
    on_line: Callable[[str], Awaitable[None] | None] | None = None,
    stop_event: asyncio.Event | None = None,
    on_run_id: Callable[[str], None] | None = None,
) -> RunResult:
    """运行一次目标；调用方负责安装目录校验与总时限。

    ``stop_event`` 仅保留给测试与兼容调用；生产路径的停止走宿主取消，
    由 ``run_raw`` 的取消清理请上游收尾并回收进程树。

    ``on_run_id`` 收到本次 ``m7a.exe`` 启动时打印的运行编号。停止和取消后的
    结算都只认它：``active_run`` 是当时的锁持有者，可能是另一个独立启动的
    运行，不能拿来当本次运行的身份证。
    """

    root = Path(root)
    target.validate()
    executable = agent_cli(root)
    if not executable.is_file():
        raise M7ACliError(
            f"安装目录缺少 {executable.name}，请先在「基本信息」里更新三月七"
        )

    args = target.cli_args()
    logger.info(f"三月七启动：{executable.name} {' '.join(args)}")

    # 本次运行的编号：优先取启动输出，其次（已提权直启、上游不打印）用子进程
    # 身份核对锁持有者后取得。停止、补发与结算都只认它。
    launched: dict[str, str] = {}
    # 本次子进程的 PID 与创建时间，用于直启模式核对归属。
    identity: dict[str, object] = {}

    def remember_process(pid: int) -> None:
        identity["pid"] = pid
        try:
            import psutil

            identity["create_time"] = psutil.Process(pid).create_time()
        except Exception as error:  # noqa: BLE001 - 拿不到创建时间就不做直启取号
            logger.warning(f"无法确认本次进程的创建时间：{error}")

    def record_run_id(run_id: str) -> None:
        if not run_id or launched.get("run_id"):
            return
        launched["run_id"] = run_id
        if on_run_id is not None:
            on_run_id(run_id)

    def sniff_launch_id(line: str) -> None:
        if launched.get("run_id"):
            return
        match = _LAUNCH_RUN_ID_RE.match(line.strip())
        if match is not None:
            record_run_id(match.group(1))

    async def relay(line: str) -> None:
        sniff_launch_id(line)
        if on_line is None:
            return
        outcome = on_line(line)
        if asyncio.iscoroutine(outcome):
            await outcome

    #: 本次尝试的身份核对日志只记一次；失败**不缓存成结论**：上游的运行锁要比
    #: 运行记录晚写盘，首次查不到时锁可能随后才出现，停止派发的下一轮重试必须
    #: 重新核对，否则一次「太早」的失败会让停止永远送不到。
    unresolved_logged = {"value": False}

    async def stop_this_run() -> bool:
        run_id = launched.get("run_id", "")
        if not run_id:
            # 已提权直启：上游不会打印编号，用本次进程身份核对锁持有者。
            run_id = await _resolve_own_run_id(root, identity)
            # 查询期间启动输出可能已经打印出编号：那就用它，别再看锁持有者。
            run_id = run_id or launched.get("run_id", "")
            if not run_id:
                if not unresolved_logged["value"]:
                    unresolved_logged["value"] = True
                    logger.warning("未能确认本次运行的编号，不向当前持锁者发送停止指令")
                return False
            record_run_id(run_id)
        return await request_stop(root, run_id)

    raw = await run_raw(
        executable,
        args,
        cwd=root,
        env=base_env(),
        timeout=timeout_seconds,
        on_line=relay,
        stop_event=stop_event,
        # 停止与超时都先请上游自己收尾：杀入口进程停不掉它拉起的管理员进程。
        # 只停本次启动的运行；无法确认归属时宁可不停，也不停当前持锁者。
        # 上游打印编号时运行记录往往还没写盘，被拒绝由 run_raw 在宽限内重试。
        on_stop_requested=stop_this_run,
        stop_grace=STOP_GRACE_SECONDS,
        # 用户停止走宿主取消，不会经过 stop_event 分支；取消清理的宽限必须
        # 与普通停止一致，不能退回到 25 秒默认值就杀进程。
        cancel_stop_budget=STOP_GRACE_SECONDS,
        on_process_started=remember_process,
    )
    record = _last_record(raw.stdout)
    result = _judge(raw, record, stop_requested=raw.stop_requested)
    if raw.stop_requested or raw.timed_out:
        # 只确认本次运行的编号是否仍在跑；锁可能已经换人。
        still_running = (
            launched.get("run_id", "")
            if await _run_still_running(root, launched.get("run_id", ""))
            else ""
        )
        if still_running:
            # 本地入口已退出，但上游任务仍在跑：如实报告，不谎称已停止/已结束。
            result.success = False
            result.stopped = False
            result.stop_unconfirmed = True
            result.message = (
                f"已请求停止，但三月七仍在运行（{still_running}）；"
                "请打开三月七确认并停止该任务"
            )
    if result.run_id:
        logger.info(
            f"三月七运行 {result.run_id} 结束：{result.status or 'unknown'}"
            f"（退出码 {raw.returncode}）"
        )
    probe.invalidate(root)
    return result
