"""启动 m7a.exe、逐行转发输出并回收进程。

只做进程边界：不解码业务、不判定成功。解码与判定由 runner 负责。
"""

from __future__ import annotations

import asyncio
import os
import re
import subprocess
import sys
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path

from auto_mas_core.host.utils import decode_bytes, get_logger

logger = get_logger("三月七进程")

# 上游在 Windows 上按控制台代码页写中文；UTF-8 优先，GBK 兜底。
_OUTPUT_ENCODINGS = ("utf-8", "utf-8-sig", "gbk", "gb18030")

# 终端颜色/光标控制序列（CSI）与 OSC 标题设置；日志与推送里都不该出现。
_ANSI = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\))")

_CHUNK = 4096
# 进程退出后留给管道排空的时间；超过就关闭读端，避免残留子进程拖住收尾。
_DRAIN_GRACE_SECONDS = 5.0
# 上游提权入口先打印运行编号、再拉起管理员进程；运行记录要等管理员进程启动后
# 才写盘。编号刚出现时 ``--control stop`` 会被直接拒绝，只补一次也可能仍太早，
# 因此在宽限期内按固定间隔重试。
_STOP_RETRY_SECONDS = 1.5


@dataclass
class RawProcessResult:
    """一次子进程的原始结果。``output_complete`` 为假表示输出可能被截断。"""

    returncode: int
    stdout: str
    stderr: str
    output_complete: bool = True
    timed_out: bool = False
    stop_requested: bool = False


def create_subprocess_kwargs() -> dict[str, object]:
    """Windows 下不弹出额外控制台窗口；其余平台沿用默认。"""

    if sys.platform != "win32":
        return {}
    return {"creationflags": subprocess.CREATE_NO_WINDOW}


def strip_ansi(text: str) -> str:
    """去掉颜色/光标控制序列；只影响展示，不改判定依据。"""

    return _ANSI.sub("", text).replace("\r", "")


def decode_line(raw: bytes) -> str:
    """按行解码并清洗控制序列；调用方保证 ``raw`` 是完整行。"""

    return strip_ansi(decode_bytes(raw, encodings=_OUTPUT_ENCODINGS))


async def _read_stream(
    stream: asyncio.StreamReader,
    sink: list[str],
    on_line: Callable[[str], Awaitable[None] | None],
) -> None:
    pending = b""
    while True:
        chunk = await stream.read(_CHUNK)
        if not chunk:
            break
        pending += chunk
        complete, _, pending = pending.rpartition(b"\n")
        if not complete:
            continue
        for raw_line in complete.split(b"\n"):
            line = decode_line(raw_line.rstrip(b"\r"))
            sink.append(line)
            if on_line is not None:
                result = on_line(line)
                if asyncio.iscoroutine(result):
                    await result
    if pending:
        line = decode_line(pending.rstrip(b"\r"))
        sink.append(line)
        if on_line is not None:
            result = on_line(line)
            if asyncio.iscoroutine(result):
                await result


def _terminate_tree(process: asyncio.subprocess.Process) -> None:
    """按进程树结束：m7a.exe 会把任务交给管理员进程，只杀根会留下孤儿。"""

    if process.returncode is not None:
        return
    try:
        import psutil

        root = psutil.Process(process.pid)
        children = root.children(recursive=True)
        for child in children:
            with suppress(psutil.Error):
                child.kill()
        with suppress(psutil.Error):
            root.kill()
        return
    except Exception as error:  # noqa: BLE001 - 进程可能已退出，退回单进程终止
        logger.debug(f"按进程树终止失败，改为终止根进程：{error}")
    with suppress(ProcessLookupError):
        process.kill()


async def _dispatch_stop(
    stop_action: Callable[[], Awaitable[bool | None]],
    *,
    process: asyncio.subprocess.Process,
    deadline: float,
) -> bool:
    """在期限内把停止指令送到本次运行，直到确认发出或入口进程退出。

    上游提权入口先打印运行编号、再拉起管理员进程，运行记录要等管理员进程启动
    后才写盘。编号刚打印时就点停，``--control stop`` 会因「找不到运行记录」被
    直接拒绝；只补一次也可能仍太早。这里沿用调用方已锁定的同一个编号重试，
    直到记录出现并受理、入口进程退出，或宽限期用完。
    """

    loop = asyncio.get_running_loop()
    announced = False
    while True:
        try:
            sent = await stop_action()
        except asyncio.CancelledError:
            raise
        except Exception as error:  # noqa: BLE001 - 失败也要继续重试或收尾
            sent = False
            if not announced:
                announced = True
                logger.warning(f"三月七停止指令失败，将在宽限期内重试：{error}")
        if sent is not False:
            return True
        now = loop.time()
        if process.returncode is not None:
            logger.warning("三月七入口进程已退出，停止指令未能送达")
            return False
        if now >= deadline:
            logger.warning("三月七停止指令在宽限期内始终未被受理")
            return False
        if not announced:
            announced = True
            logger.warning("三月七停止指令暂未被受理，将在宽限期内沿用同一运行编号重试")
        await asyncio.sleep(min(_STOP_RETRY_SECONDS, deadline - now))


async def _await_stop(task: asyncio.Future[bool], deadline: float) -> None:
    """限时等待停止任务；取尽异常，避免未检索告警。"""

    remaining = max(0.0, deadline - asyncio.get_running_loop().time())
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=remaining)
    except TimeoutError:
        logger.warning("取消时等待三月七停止指令超时，改为等待进程自行退出")
        if not task.done():
            task.cancel()
    except asyncio.CancelledError:
        pass
    except Exception as error:  # noqa: BLE001 - 停止失败同样要等进程退出再终止
        logger.warning(f"三月七停止指令失败：{error}")
    finally:
        if task.done() and not task.cancelled():
            task.exception()


async def _cancel_cleanup(
    stop_task: asyncio.Future[bool] | None,
    stop_action: Callable[[], Awaitable[bool | None]] | None,
    process: asyncio.subprocess.Process,
    *,
    stop_budget: float,
) -> None:
    """取消时的收尾：请上游停止，再用同一期限等进程自己退出，超时才终止。

    ``stop_task`` 是本次尝试已经发起的停止派发任务。取消只等它，不重新查询，
    免得第一次停止已让 A 退出、B 刚接锁时把停止指令发给 B。取消早于任何停止
    请求（``stop_task`` 为空）时，用 ``stop_action`` 在剩余宽限内发起一次派发；
    ``stop_action`` 在本次尝试内锁定编号，重试也只会发给同一个运行。
    上游 ``--control stop`` 的回执只表示「收到指令」：它最多再等自己的
    ``STOP_GRACE_SECONDS`` 看任务是否结束，任务仍在跑也会返回成功。因此不能
    一回执就杀进程树，必须把剩余宽限留给任务收尾；直接由 MAS 启动的任务如果
    还在写运行记录，提前强杀会留下半截状态。
    """

    loop = asyncio.get_running_loop()
    deadline = loop.time() + stop_budget
    if stop_task is None and stop_action is not None:
        stop_task = asyncio.ensure_future(
            _dispatch_stop(stop_action, process=process, deadline=deadline)
        )
    if stop_task is not None:
        await _await_stop(stop_task, deadline)

    wait_task = asyncio.ensure_future(process.wait())
    remaining = deadline - loop.time()
    exited = False
    if remaining > 0:
        try:
            await asyncio.wait_for(asyncio.shield(wait_task), timeout=remaining)
            exited = True
        except TimeoutError:
            pass
    if exited:
        return

    logger.warning("三月七在停止宽限内未退出，终止进程树")
    _terminate_tree(process)
    with suppress(TimeoutError, asyncio.TimeoutError, asyncio.CancelledError):
        await asyncio.wait_for(asyncio.shield(wait_task), timeout=_DRAIN_GRACE_SECONDS)


async def run_raw(
    executable: Path,
    args: list[str],
    *,
    cwd: Path,
    env: Mapping[str, str],
    timeout: float,
    on_line: Callable[[str], Awaitable[None] | None] | None = None,
    stop_event: asyncio.Event | None = None,
    on_stop_requested: Callable[[], Awaitable[bool | None]] | None = None,
    stop_grace: float = 30.0,
    cancel_stop_budget: float = 25.0,
    on_process_started: Callable[[int], None] | None = None,
) -> RawProcessResult:
    """执行一条命令并等待结束。

    超时或被要求停止时，先调用 ``on_stop_requested``（向上去游发停止指令），
    再等 ``stop_grace`` 秒；仍未退出才按进程树终止并标记 ``timed_out``。
    回调返回 ``False`` 表示命令没有真正发出（例如运行记录还没写盘、查不到
    运行编号），会在同一宽限内按固定间隔重试同一目标；返回 ``None``/``True``
    视为已发出。

    ``on_process_started`` 收到子进程 PID：已是管理员时上游不打印运行编号，
    调用方要用它核对锁持有者是否就是本次进程。
    """

    stdout_lines: list[str] = []
    stderr_lines: list[str] = []
    process = await asyncio.create_subprocess_exec(
        str(executable),
        *args,
        cwd=str(cwd),
        env=dict(env),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        **create_subprocess_kwargs(),
    )
    assert process.stdout is not None and process.stderr is not None
    if on_process_started is not None:
        try:
            on_process_started(process.pid)
        except Exception as error:  # noqa: BLE001 - 身份记录失败不阻止运行
            logger.warning(f"记录子进程身份失败：{error}")
    # 读流由本协程持有：随命令一起结束，取消时一并收尾，不产生游离任务。
    # 两个流各自成任务：gather 在第一个异常时即完成，另一个若仍包在 gather 里
    # 就再也拿不到句柄，收尾时无法等它结束、也就关不掉管道。
    out_reader = asyncio.ensure_future(
        _read_stream(process.stdout, stdout_lines, on_line)
    )
    err_reader = asyncio.ensure_future(
        _read_stream(process.stderr, stderr_lines, on_line)
    )
    read_tasks = (out_reader, err_reader)
    timed_out = False
    stop_requested = False
    #: 本次尝试唯一的停止派发任务。取消清理直接共用它，不另起一次查询：第一次
    #: 停止可能已让 A 退出，此时重新查锁持有者会查到刚接锁的 B 并发错指令。
    stop_task: asyncio.Task[bool] | None = None
    grace_used = False

    async def request_stop_once(stop_deadline: float) -> None:
        nonlocal stop_requested, stop_task
        if stop_requested:
            return
        stop_requested = True
        if on_stop_requested is None:
            return
        # 独立成任务并 shield：宿主取消只打断等待，真正的停止指令继续发完。
        stop_task = asyncio.ensure_future(
            _dispatch_stop(on_stop_requested, process=process, deadline=stop_deadline)
        )
        try:
            await asyncio.shield(stop_task)
        except asyncio.CancelledError:
            # 命令还在发；取消清理会等待同一个任务，不会重查编号。
            raise
        except Exception as error:  # noqa: BLE001 - 停止失败也要继续收尾
            logger.warning(f"三月七停止指令失败：{error}")

    try:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while process.returncode is None:
            now = loop.time()
            for reader in read_tasks:
                if reader.done() and not reader.cancelled():
                    # result() 会重新抛出读流或回调的异常；exception() 只返回值。
                    reader.result()
            if stop_event is not None and stop_event.is_set() and not stop_requested:
                logger.info("收到停止请求，先向三月七发送停止指令")
                stop_deadline = now + stop_grace
                await request_stop_once(stop_deadline)
                deadline = min(deadline, stop_deadline)
                grace_used = True
            if now >= deadline and not grace_used and on_stop_requested is not None:
                # 超时也先请上游自己收尾：直接杀入口进程停不掉它拉起的管理员进程，
                # 游戏会继续被驱动。给一次宽限；仍不退出才按进程树终止。
                grace_used = True
                logger.warning(
                    f"三月七命令超过 {timeout:.0f} 秒，先请求上游停止，宽限 {stop_grace:.0f} 秒"
                )
                stop_deadline = now + stop_grace
                await request_stop_once(stop_deadline)
                deadline = stop_deadline
                continue
            if now >= deadline:
                timed_out = True
                logger.warning(
                    "三月七命令已到停止/超时期限，终止进程树"
                    if stop_requested
                    else f"三月七命令超过 {timeout:.0f} 秒未结束，终止进程树"
                )
                _terminate_tree(process)
                with suppress(TimeoutError, asyncio.TimeoutError):
                    await asyncio.wait_for(process.wait(), timeout=_DRAIN_GRACE_SECONDS)
                break
            await asyncio.sleep(0.2)
    except asyncio.CancelledError:
        # 宿主取消（停止任务、停用插件、强制清理）会直接打断上面的轮询。
        # 不在这里收尾的话，m7a.exe 与它拉起的管理员进程会继续操控游戏。
        # 已发起的停止任务原样交给清理共用；只有从未发起过（取消早于超时/
        # 停止请求）才由清理发起一次。``on_stop_requested`` 在本次尝试内锁定
        # 编号，补发只会再发给同一个运行。
        stop_action = on_stop_requested
        cancel_cleanup = asyncio.ensure_future(
            _cancel_cleanup(
                stop_task, stop_action, process, stop_budget=cancel_stop_budget
            )
        )
        # 收尾期间再次被取消也要等它走完，不能把孤儿进程留给宿主。
        while not cancel_cleanup.done():
            try:
                await asyncio.shield(cancel_cleanup)
            except asyncio.CancelledError:
                continue
        raise
    except Exception:
        # 读流或输出回调出错：同样不能把子进程留在后台继续操控游戏。
        _terminate_tree(process)
        raise
    finally:
        output_complete = True
        # 等两个读流都结束——一个读流/回调抛错时，另一个可能仍在读，不能提前
        # 返回，否则管道与子进程传输层会留到事件循环关闭后才被 GC。
        drain = asyncio.gather(*read_tasks, return_exceptions=True)
        try:
            await asyncio.wait_for(drain, timeout=_DRAIN_GRACE_SECONDS)
        except TimeoutError:
            # wait_for 已取消 gather 及其两个读流；显式取消并回收后关闭管道。
            output_complete = False
            for task in read_tasks:
                task.cancel()
            await asyncio.gather(*read_tasks, return_exceptions=True)
            for stream in (process.stdout, process.stderr):
                transport = getattr(stream, "_transport", None)
                if transport is not None:
                    with suppress(Exception):
                        transport.close()
        # 异常路径只发了终止信号就返回；这里补一次带超时的回收，确保管道在
        # 协程返回前释放，不留给事件循环关闭后的 GC。正常结束时 wait() 立即返回。
        if process.returncode is None:
            with suppress(TimeoutError, asyncio.TimeoutError):
                await asyncio.wait_for(process.wait(), timeout=_DRAIN_GRACE_SECONDS)

    return RawProcessResult(
        returncode=process.returncode if process.returncode is not None else -1,
        stdout="\n".join(stdout_lines),
        stderr="\n".join(stderr_lines),
        output_complete=output_complete,
        timed_out=timed_out,
        stop_requested=stop_requested,
    )


def base_env(extra: Mapping[str, str] | None = None) -> dict[str, str]:
    """子进程环境：继承宿主环境，只钉住 Python 的 UTF-8 输出，不改 MARCH7TH_*。

    上游自己会处理控制台编码与暂停；托管侧只声明「输出是 UTF-8」，
    其余交给上游配置，避免和用户在上游里的设置互相覆盖。
    """

    env = dict(os.environ)
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    if extra:
        env.update(extra)
    return env
