"""L4 单账号执行：按绑定目标运行上游任务或流程，处理重试与结果。"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Awaitable, Iterable
from dataclasses import replace
from pathlib import Path
from typing import Any

from auto_mas_core import AutoProxyWorker, DeviceHandle, UserEntry
from auto_mas_core.host.utils import get_logger

from m7a_adapter.cli import probe
from m7a_adapter.cli.errors import EXIT_BUSY, M7ACliError, is_retryable_exit
from m7a_adapter.cli.runner import RunResult, RunTarget, run_target
from m7a_adapter.config.user import M7AUserConfig
from m7a_adapter.notify import send_result
from m7a_adapter.tasks.expander import M7AExpander, now_iso

logger = get_logger("三月七账号")

BUSY_RETRY_DELAY_SECONDS = 20.0
FLUSH_INTERVAL_SECONDS = 1.0
#: 停止后补查运行记录的时限；取消清理已经等了一个宽限期，不能再无限等 --status。
RECOVERY_PROBE_TIMEOUT_SECONDS = 15.0
#: 调度台展示的滚动窗口行数；上游完整日志仍在其安装目录的 logs/ 下。
LOG_WINDOW_LINES = 400


def _int_or(value: object, default: int) -> int:
    """上游 JSON 来自外部进程：坏值只降级为默认值，不能让整条停止结算失败。"""

    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


class M7AWorker(AutoProxyWorker):
    """一个账号的一次调度：目标 → 上游进程 → 结果与通知。"""

    # 取消时本层已经写好账号结果（成功/已取消/未确认停止），不要让宿主把
    # 节点一律改成「已取消」，否则通知与账号页会互相矛盾。
    mark_user_cancelled = False

    def __init__(
        self,
        expander: M7AExpander,
        user,
        config: UserEntry | M7AUserConfig | None,
        *,
        device: DeviceHandle | None = None,
    ) -> None:
        super().__init__(expander, user, config, device=device)
        self.expander: M7AExpander = expander
        self._log_buffer: list[str] = []
        self._window: deque[str] = deque(maxlen=LOG_WINDOW_LINES)
        self._last_flush = 0.0

    def account(self) -> M7AUserConfig:
        config = self.user_config
        assert isinstance(config, M7AUserConfig), "账号配置类型错误"
        return config

    def target(self) -> RunTarget:
        config = self.account()
        return RunTarget(
            kind=config.Info.TargetKind,
            task=config.Info.Task,
            workflow=config.Info.Workflow,
            account=config.Info.Account,
        )

    def _stopped(self) -> bool:
        """宿主先标 cancelled 再取消任务；两者都表示用户要求停止。"""

        return self.cancelled or self.expander.stop_requested()

    async def main_logic(self) -> None:
        config = self.account()
        target = self.target()
        root = Path(self.expander.script_config.Info.Path)
        run_config = self.expander.script_config.Run
        attempts = max(1, int(run_config.RunTimesLimit))
        attempt_timeout = float(run_config.RunTimeLimit) * 60
        hard_deadline = time.monotonic() + float(run_config.HardTimeLimit) * 60
        label = target.describe()

        await self._push(f"账号「{config.Info.Name}」开始运行三月七{label}")
        last: RunResult | None = None
        # 本次尝试的根运行编号：发停止指令时查到的锁持有者编号会填进来。
        # --status 的 recent_runs 摘要不带 parent_run_id，事后无法区分轮流子账号
        # 记录，只能靠这个编号匹配本次运行的记录。每次尝试重新收集，避免用上
        # 前一次尝试（或前一次停止后刚接锁的另一轮）的编号。
        attempt_ids: list[str] = []

        def remember_run_id(run_id: str) -> None:
            if run_id and (not attempt_ids or attempt_ids[-1] != run_id):
                attempt_ids.append(run_id)

        in_attempt = False
        try:
            for attempt in range(1, attempts + 1):
                if self._stopped():
                    break
                remaining = hard_deadline - time.monotonic()
                if remaining <= 0:
                    await self._push("已到单账号总时限，停止重试")
                    break
                if attempt > 1:
                    await self._push(f"第 {attempt}/{attempts} 次尝试：{label}")
                attempt_ids.clear()
                in_attempt = True
                result = await run_target(
                    root,
                    target,
                    timeout_seconds=min(attempt_timeout, remaining),
                    on_line=self._output_line,
                    on_run_id=remember_run_id,
                )
                in_attempt = False
                last = result
                if result.success:
                    break
                if result.stopped:
                    break
                retryable = is_retryable_exit(result.returncode) or result.timed_out
                if not retryable or attempt >= attempts:
                    break
                if result.returncode == EXIT_BUSY:
                    delay = BUSY_RETRY_DELAY_SECONDS
                else:
                    delay = min(30.0, 5.0 * attempt)
                await self._push(f"{result.message}，{delay:.0f} 秒后重试")
                if await self._sleep_or_stop(delay):
                    break
            await self._flush_log()
        except asyncio.CancelledError:
            # 取消会直接打断 run_target，本次尝试拿不到返回结果：
            # 从上游运行记录恢复结论，写完结果后再原样上抛交给宿主收尾。
            await self._run_protected(
                self._record_stop_after_cancel(
                    last,
                    label,
                    in_attempt=in_attempt,
                    # 本次尝试锁定的编号；一次都没拿到时为空，交给恢复逻辑
                    # 按 active_run 判断，不借用别的运行。
                    known_run_id=attempt_ids[-1] if attempt_ids else "",
                ),
                swallow_errors=True,
            )
            raise

        interrupted = await self._run_protected(
            self._finalize_outcome(last, label), swallow_errors=False
        )
        if interrupted:
            raise asyncio.CancelledError

    async def _run_protected(
        self, coro: Awaitable[None], *, swallow_errors: bool
    ) -> bool:
        """跑完结果收尾并忽略后续取消，返回期间是否收到过取消。

        收尾里的字段写入与 ``commit()`` 必须一次做完；宿主再次取消只应推迟
        上抛，不能留下「字段已改、提交没做」的半截状态。收尾自身抛错也不
        能从循环里冒出：``swallow_errors`` 时只记日志，否则会把「用户停止」
        换成「异常」上抛给宿主。
        """

        task = asyncio.ensure_future(coro)
        interrupted = False
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                interrupted = True
                continue
            except BaseException:  # noqa: BLE001 - 收尾异常统一在下面处理
                # 内层协程抛错时 ``asyncio.shield`` 会直接重抛该异常，而循环
                # 只打算忽略取消：不在这里上抛，退出循环后按 ``task.exception()``
                # 与 ``swallow_errors`` 决定记日志还是重抛。
                break
        if task.cancelled():
            if not swallow_errors:
                raise asyncio.CancelledError
            logger.warning("三月七结果收尾被取消，未能写完")
            return interrupted
        failure = task.exception()
        if failure is not None:
            if not swallow_errors:
                raise failure
            logger.opt(exception=failure).warning("三月七停止结果写入失败")
        return interrupted

    async def _finalize_outcome(self, last: RunResult | None, label: str) -> None:
        await self._flush_log()
        if self._stopped() and not (
            last is not None and (last.success or last.stop_unconfirmed)
        ):
            await self._settle_cancelled(last, label)
            return
        if last is None:
            # 总时限在第一次尝试前就耗尽。
            await self.expander.record_user_state(
                self.user_info, status="异常", reason="已到单账号总时限，未开始运行"
            )
            return
        await self._finish_result(last, label)

    async def _record_stop_after_cancel(
        self,
        last: RunResult | None,
        label: str,
        *,
        in_attempt: bool,
        known_run_id: str,
    ) -> None:
        """取消打断了本次尝试：按上游记录恢复结论后再收尾。

        取消也可能落在成功结果之后，此时 ``last`` 已有结论，不必再查记录。
        """

        await self._flush_log()
        if in_attempt:
            # 取消打断的正是本次尝试：结论以本次尝试为准。
            recovered = await self._recover_cancelled_run(known_run_id)
            if (
                last is not None
                and not recovered.status
                and not recovered.stop_unconfirmed
            ):
                # 没有本次运行的记录：结论只能是用户停止；保留上一次尝试的
                # 说明便于排查，但不借用它的编号与结论。
                recovered = replace(
                    recovered, message=last.message or recovered.message
                )
            if not recovered.stopped and not recovered.stop_unconfirmed:
                # 成功，或取消生效前上游已报告失败：按普通结果收尾。
                await self._finish_result(recovered, label)
                return
            await self._settle_cancelled(recovered, label)
            return
        if last is not None and last.success:
            # 取消落在成功结果之后：成功仍是成功。
            await self._finish_result(last, label)
            return
        # 取消落在两次尝试之间：上一次尝试的失败不算本次结论。
        await self._settle_cancelled(last, label)

    async def _recover_cancelled_run(self, known_run_id: str) -> RunResult:
        """取消打断了 run_target，读上游本次运行记录补齐编号与停止确认。

        只认本次运行自己打印的编号（``known_run_id``）：``--status`` 的
        ``recent_runs`` 摘要不含 ``parent_run_id``，且 ``active_run`` 是当时的
        锁持有者，可能已是另一个独立启动的运行。拿不到编号时就不读任何记录，
        只按用户停止收尾，绝不借用当前持锁者的结果。
        """

        root = Path(self.expander.script_config.Info.Path)
        if not known_run_id:
            # 无法确认本次运行的编号：不借用任何记录，但至少要看看是否还有
            # 任务在跑——有的话不能报「已取消」，那会掩盖仍在操作的进程。
            return await self._settle_unidentified(root)
        try:
            # 取消清理已经把子进程送回上游，这里再等 --status 必须有上限：
            # 否则用户点「停止」后界面会被一次卡住的查询拖住。超时会取消内部
            # run_raw，其取消清理预算已收紧到几秒，实际拖尾有限。
            snapshot = await asyncio.wait_for(
                probe.status_fresh(root), timeout=RECOVERY_PROBE_TIMEOUT_SECONDS
            )
        except (M7ACliError, OSError, TimeoutError) as error:
            logger.warning(f"三月七停止后读取运行记录失败：{error}")
            return RunResult(
                success=False,
                returncode=-1,
                run_id=known_run_id,
                stopped=True,
                message="用户停止",
            )
        active_id = str((snapshot.active_run or {}).get("run_id") or "")
        run_id = known_run_id
        record = self._record_for_run(snapshot.recent_runs, run_id)
        status = str(record.get("status") or "")
        if not status:
            # 本次编号还没有记录：锁仍指向它说明仍在运行，否则无法确认已停止。
            if active_id == run_id:
                return RunResult(
                    success=False,
                    returncode=-1,
                    run_id=run_id,
                    status="running",
                    stop_unconfirmed=True,
                    message="已请求停止，但三月七仍在运行；请打开三月七确认并停止该任务",
                )
            return RunResult(
                success=False,
                returncode=-1,
                run_id=run_id,
                stopped=True,
                message="用户停止",
            )
        if status == "running":
            return RunResult(
                success=False,
                returncode=-1,
                run_id=run_id,
                status=status,
                stop_unconfirmed=True,
                message="已请求停止，但三月七仍在运行；请打开三月七确认并停止该任务",
                record=dict(record),
            )
        if status == "success":
            return RunResult(
                success=True,
                returncode=0,
                run_id=run_id,
                status=status,
                message="执行完成",
                record=dict(record),
            )
        reason = str(record.get("reason") or record.get("error") or "").strip()
        if status in ("failed", "blocked"):
            return RunResult(
                success=False,
                returncode=_int_or(record.get("exit_code"), 1),
                run_id=run_id,
                status=status,
                error=reason,
                message=f"用户停止前上游已报告失败：{reason or status}",
                record=dict(record),
            )
        # stopped / interrupted / aborted：都按用户停止收尾。
        return RunResult(
            success=False,
            returncode=-1,
            run_id=run_id,
            status=status,
            stopped=True,
            message="用户停止",
            record=dict(record),
        )

    async def _settle_unidentified(self, root: Path) -> RunResult:
        """认不出本次运行编号时的结论：只看「是否还有任务在跑」，不借用记录。

        存在 ``active_run`` 时无法确认那是不是我们那一轮，报「已取消」会掩盖
        仍在操作游戏的进程；查询失败只能按用户停止处理。锁持有者可能是另一
        轮独立运行（B）：认不出归属时只报「无法确认本轮是否已停止」，不把
        B 的编号拼进结论，也不指挥用户去停 B；确认归属（拿到本次编号）后
        才按本次编号给具体的停止建议。
        """

        try:
            snapshot = await asyncio.wait_for(
                probe.status_fresh(root), timeout=RECOVERY_PROBE_TIMEOUT_SECONDS
            )
        except (M7ACliError, OSError, TimeoutError) as error:
            logger.warning(f"三月七停止后读取运行状态失败：{error}")
            return RunResult(
                success=False, returncode=-1, stopped=True, message="用户停止"
            )
        active_id = str((snapshot.active_run or {}).get("run_id") or "")
        if active_id:
            # 归属无法确认：只报本轮状态不可确认。编号不填进结果（不能借来
            # 覆盖账号页的 LastRunId），消息里也不出现，避免指挥用户停另一轮。
            return RunResult(
                success=False,
                returncode=-1,
                status="running",
                stop_unconfirmed=True,
                message="无法确认本轮是否已停止",
            )
        return RunResult(success=False, returncode=-1, stopped=True, message="用户停止")

    @staticmethod
    def _record_for_run(
        records: Iterable[object] | None, run_id: str
    ) -> dict[str, Any]:
        """按编号精确取运行记录；摘要不带父子字段，编号是唯一可靠的匹配方式。"""

        for record in records or ():
            if isinstance(record, dict) and str(record.get("run_id") or "") == run_id:
                return record
        return {}

    async def _settle_cancelled(self, last: RunResult | None, label: str) -> None:
        """用户停止的收尾；未确认停止时不许写成「已取消」。

        任务级「任务点」仍由宿主的取消分支记成 cancelled（``AutoProxyWorker``
        只看 ``self.cancelled``），账号节点与通知才是本专项的结论来源。
        """

        await self._flush_log()
        config = self.account()
        unconfirmed = last is not None and last.stop_unconfirmed
        status = "异常" if unconfirmed else "已取消"
        detail = (last.message if unconfirmed else "") or ""
        node_reason = detail or ("异常" if unconfirmed else "用户停止")
        # 通知里保留最后一次尝试的消息，用户才知道停止前发生过什么。
        notify_message = detail or (
            (last.message if last is not None else "") or "用户停止"
        )
        if last is not None and last.run_id:
            # 已经跑过一次上游时同步写回运行编号，别让界面继续显示上一次的编号；
            # 没拿到编号（记录缺失）时保留原值，不写空串。
            config.Data.LastRunId = last.run_id
        config.Data.LastStatus = status
        config.Data.LastError = detail[:500]
        config.Data.LastFinishedAt = now_iso()
        await config.commit()
        await self._push(f"账号「{config.Info.Name}」{label}{detail or '已停止'}")
        await self.expander.record_user_state(
            self.user_info, status=status, reason=node_reason
        )
        if last is not None:
            # 与 _finish_result 的取消路径一致：通知里标成「已取消」，
            # 但保留最后一次尝试的消息便于排查。
            await send_result(
                user_config=config,
                account_name=config.Info.Name,
                target=label,
                result=replace(
                    last,
                    success=False,
                    stopped=not unconfirmed,
                    stop_unconfirmed=unconfirmed,
                    message=notify_message,
                ),
            )

    async def _finish_result(self, result: RunResult, label: str) -> None:
        config = self.account()
        config.Data.LastRunId = result.run_id
        config.Data.LastStatus = (
            "完成" if result.success else "已取消" if result.stopped else "异常"
        )
        config.Data.LastError = (
            "" if result.success else (result.error or result.message)[:500]
        )
        config.Data.LastFinishedAt = now_iso()
        await config.commit()

        if result.success:
            await self._push(f"账号「{config.Info.Name}」{label}执行完成")
            await self.expander.record_user_state(
                self.user_info, status="完成", reason="执行完成"
            )
        elif result.stopped:
            await self._push(f"账号「{config.Info.Name}」{label}已停止")
            await self.expander.record_user_state(
                self.user_info, status="已取消", reason="用户停止"
            )
        else:
            reason = (result.error or result.message or "执行失败").strip()
            await self._push(f"账号「{config.Info.Name}」{label}执行失败：{reason}")
            await self.expander.record_user_state(
                self.user_info, status="异常", reason=reason
            )
        await send_result(
            user_config=config,
            account_name=config.Info.Name,
            target=label,
            result=result,
        )

    async def _output_line(self, line: str) -> None:
        """上游输出按节流批量写调度台。

        由运行器按行等待：写日志的背压直接作用在读流上，不产生游离任务。
        """

        text = line.rstrip()
        if not text.strip():
            return
        self._log_buffer.append(text)
        now = time.monotonic()
        if now - self._last_flush >= FLUSH_INTERVAL_SECONDS:
            await self._flush_log(now)

    async def _flush_log(self, now: float | None = None) -> None:
        """把缓冲并入滚动窗口后整段写回。

        调度台日志是固定长度的滚动窗口：逐行拼接会让字符串随运行时长无限增长，
        每次提交都复制全文，长时间任务会变成 O(n²) 并拖慢读流。
        """

        if not self._log_buffer:
            self._last_flush = time.monotonic()
            return
        self._window.extend(self._log_buffer)
        self._log_buffer.clear()
        self._last_flush = time.monotonic() if now is None else now
        await self._write_window()

    async def _write_window(self) -> None:
        try:
            await self.script_info.set_log("\n".join(self._window))
        except Exception as error:  # noqa: BLE001 - 日志失败不改变任务结果
            logger.warning(f"三月七日志写入调度台失败：{error}")

    async def _push(self, message: str) -> None:
        """立即写一行流程日志（开始、结束、失败原因等关键节点）。"""

        self._window.extend(self._log_buffer)
        self._log_buffer.clear()
        self._window.append(message)
        self._last_flush = time.monotonic()
        await self._write_window()

    async def final_task(self) -> None:
        """宿主不再替本层结算取消：兜底把停在「等待/运行」的账号记为「已取消」。

        ``ModeWorker.final_task`` 只在 ``_entered`` 之后调用 ``finish()``；用户在
        首次 ``set_state("运行")`` 之前点停止时两者都不会执行，而
        ``mark_user_cancelled = False`` 又关掉了宿主的兜底改写，节点会一直停在
        「等待」。这里在主流程未进入的取消路径上补齐。
        """

        await super().final_task()
        if (
            not self._entered
            and self._stopped()
            and self.user_info.status in ("等待", "运行")
        ):
            # 只有派发到本执行器的账号才会走到这里，停在初始状态说明主流程
            # 没来得及开始；取消后按用户停止结算。
            await self.user_info.set_state(status="已取消")

    async def finish(self) -> None:
        """宿主不再替本层结算取消：兜底把停在「运行」的账号记为「已取消」。"""

        if self._stopped() and self.user_info.status == "运行":
            await self.user_info.set_state(status="已取消")

    async def _sleep_or_stop(self, seconds: float) -> bool:
        """可被停止打断的等待；返回是否被停止。

        宿主只通过取消传播停止，没有可等待的事件：短步轮询停止标记，
        取消本身会直接打断 ``sleep`` 并由 ``main_logic`` 的取消分支收尾。
        """

        deadline = time.monotonic() + seconds
        while True:
            if self._stopped():
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            await asyncio.sleep(min(0.2, remaining))


__all__ = ["M7AWorker"]
