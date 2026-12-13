"""只读查询：``--status`` / ``--list`` / ``--list-workflows`` / ``--version``。

结果按安装目录与命令缓存 30 秒，避免声明式下拉框每次渲染都起进程；
写操作（运行、更新）后调用 :func:`invalidate` 让下一次读取重新查询。
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from auto_mas_core.host.utils import get_logger

from m7a_adapter.cli.errors import M7ACliError, M7ANotInstalled, M7AUnsupported
from m7a_adapter.installation.paths import agent_cli, read_version

logger = get_logger("三月七查询")

CACHE_SECONDS = 30.0
PROBE_TIMEOUT_SECONDS = 60.0


@dataclass(frozen=True)
class OptionItem:
    value: str
    label: str


@dataclass(frozen=True)
class AccountItem:
    uid: str
    name: str
    rotate: bool = False
    issue: str | None = None


@dataclass
class UpstreamStatus:
    """``m7a.exe --status`` 中托管用得到的部分；未知字段保留在 ``raw``。"""

    version: str = ""
    install_dir: str = ""
    config_file: str = ""
    data_dir: str = ""
    elevation: str = ""
    first_run_completed: bool = True
    game_path_exists: bool = True
    cloud_game_enable: bool = False
    gui_running: bool | None = None
    active_run: dict[str, Any] | None = None
    #: 最近的运行记录（新的在前）；停止/取消后被中断的调用用它恢复结论。
    recent_runs: list[dict[str, Any]] = field(default_factory=list)
    accounts: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def accounts_effective(self) -> bool:
        return bool(self.accounts.get("effective"))

    def account_items(self) -> list[AccountItem]:
        items: list[AccountItem] = []
        for raw in self.accounts.get("list") or []:
            if not isinstance(raw, dict):
                continue
            uid = str(raw.get("uid") or "").strip()
            if not uid:
                continue
            items.append(
                AccountItem(
                    uid=uid,
                    name=str(raw.get("name") or uid),
                    rotate=bool(raw.get("rotate")),
                    issue=str(raw["issue"]) if raw.get("issue") else None,
                )
            )
        return items

    def blocking_reason(self) -> str | None:
        """运行前必须由用户先处理的环境问题。"""

        if not self.first_run_completed:
            return "三月七首次使用尚未确认，请先打开三月七图形界面由本人确认免责声明"
        if not self.game_path_exists and not self.cloud_game_enable:
            return "三月七里没有有效的游戏路径，请先打开三月七设置游戏路径，或启用云·星穹铁道"
        return None

    def elevation_hint(self) -> str | None:
        if self.elevation == "uac":
            return (
                "运行时三月七会弹出 UAC，需要有人在电脑前点「是」；"
                "无人值守请在三月七图形界面由本人开启「免 UAC 运行」"
            )
        return None


@dataclass
class _CacheEntry:
    at: float
    value: Any


_cache: dict[tuple[str, str], _CacheEntry] = {}
_locks: dict[tuple[str, str], asyncio.Lock] = {}


def invalidate(root: Path | str | None = None) -> None:
    """清空缓存；``root`` 为空时清空全部安装。"""

    if root is None:
        _cache.clear()
        return
    key = str(Path(str(root)))
    for item in [k for k in _cache if k[0] == key]:
        _cache.pop(item, None)


def _lock_for(key: tuple[str, str]) -> asyncio.Lock:
    lock = _locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _locks[key] = lock
    return lock


def _now() -> float:
    return datetime.now(UTC).timestamp()


async def _cached(key: tuple[str, str], loader):
    entry = _cache.get(key)
    if entry is not None and _now() - entry.at < CACHE_SECONDS:
        return entry.value
    async with _lock_for(key):
        entry = _cache.get(key)
        if entry is not None and _now() - entry.at < CACHE_SECONDS:
            return entry.value
        value = await loader()
        _cache[key] = _CacheEntry(at=_now(), value=value)
        return value


async def _run_json(
    root: Path, args: list[str], *, timeout: float = PROBE_TIMEOUT_SECONDS
) -> Any:
    from m7a_adapter.cli.process import COMMAND_CLEANUP_SECONDS, base_env, run_raw

    result = await run_raw(
        agent_cli(root),
        args,
        cwd=root,
        env=base_env(),
        timeout=max(0.1, timeout),
        # 停止派发会限时取消卡住的查询：默认 25 秒清理会让它越过自己的预算。
        cancel_stop_budget=COMMAND_CLEANUP_SECONDS,
    )
    if result.timed_out:
        raise M7ACliError(f"三月七查询超时：{' '.join(args)}")
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip().splitlines()
        raise M7ACliError(
            f"三月七查询失败（退出码 {result.returncode}）："
            f"{detail[-1] if detail else ' '.join(args)}"
        )
    payload = _parse_json(result.stdout)
    if payload is None:
        raise M7ACliError(f"三月七没有返回可解析的 JSON：{' '.join(args)}")
    return payload


def _parse_json(text: str) -> Any | None:
    """解析上游输出里的 JSON，容忍前后的普通日志。

    ``--status`` 是缩进的多行 JSON，``--list*`` 是单行 JSON。上游在输出前后
    可能打印日志行（导入配置、迁移、OCR 初始化），所以按以下顺序尝试：
    整段 → 每个以 ``{`` / ``[`` 开头的行到全文结尾 → 单行。
    """

    stripped = text.strip()
    if not stripped:
        return None
    try:
        return json.loads(stripped)
    except ValueError:
        pass

    lines = text.splitlines()
    offsets: list[int] = []
    position = 0
    for line in lines:
        if line.lstrip()[:1] in ("{", "["):
            offsets.append(position + len(line) - len(line.lstrip()))
        position += len(line) + 1  # +1 为换行符
    for offset in reversed(offsets):
        candidate = text[offset:].strip()
        for closer in ("}", "]"):
            end = candidate.rfind(closer)
            if end <= 0:
                continue
            try:
                return json.loads(candidate[: end + 1])
            except ValueError:
                continue
    return None


async def status(root: Path) -> UpstreamStatus:
    root = Path(root)

    async def load() -> UpstreamStatus:
        return await status_fresh(root)

    return await _cached((str(root), "status"), load)


async def status_fresh(root: Path) -> UpstreamStatus:
    """绕过缓存查询一次状态；停止任务前必须看到当前运行。"""

    probe_root = Path(root)
    payload = await _run_json(probe_root, ["--status"])
    if not isinstance(payload, dict):
        raise M7ACliError("三月七 --status 返回的不是 JSON 对象")
    accounts = payload.get("accounts")
    active = payload.get("active_run")
    recent = payload.get("recent_runs")
    return UpstreamStatus(
        version=str(payload.get("version") or read_version(probe_root)),
        install_dir=str(payload.get("install_dir") or probe_root),
        config_file=str(payload.get("config_file") or ""),
        data_dir=str(payload.get("data_dir") or ""),
        elevation=str(payload.get("elevation") or ""),
        first_run_completed=bool(payload.get("first_run_completed", True)),
        game_path_exists=bool(payload.get("game_path_exists", True)),
        cloud_game_enable=bool(payload.get("cloud_game_enable", False)),
        gui_running=payload.get("gui_running"),
        active_run=active if isinstance(active, dict) else None,
        recent_runs=(
            [item for item in recent if isinstance(item, dict)]
            if isinstance(recent, list)
            else []
        ),
        accounts=accounts if isinstance(accounts, dict) else {},
        raw=payload,
    )


async def tasks(root: Path) -> list[OptionItem]:
    root = Path(root)

    async def load() -> list[OptionItem]:
        payload = await _run_json(root, ["--list", "--json"])
        if not isinstance(payload, list):
            raise M7ACliError("三月七 --list 返回的不是 JSON 数组")
        items: list[OptionItem] = []
        for raw in payload:
            if not isinstance(raw, dict):
                continue
            value = str(raw.get("id") or "").strip()
            if value:
                items.append(
                    OptionItem(value=value, label=str(raw.get("name") or value))
                )
        return items

    return await _cached((str(root), "tasks"), load)


async def workflows(root: Path) -> list[OptionItem]:
    root = Path(root)

    async def load() -> list[OptionItem]:
        payload = await _run_json(root, ["--list-workflows", "--json"])
        if not isinstance(payload, dict):
            raise M7ACliError("三月七 --list-workflows 返回的不是 JSON 对象")
        return [
            OptionItem(value=str(name), label=str(name))
            for name in payload.get("workflows") or []
            if str(name).strip()
        ]

    return await _cached((str(root), "workflows"), load)


async def account_options(root: Path) -> list[OptionItem]:
    """账号下拉：空值=当前登录，all=上游轮流，其余为具体账号。"""

    try:
        snapshot = await status(root)
    except (M7ACliError, M7ANotInstalled, M7AUnsupported, OSError) as error:
        logger.warning(f"读取三月七账号失败，下拉只提供当前登录：{error}")
        return [OptionItem(value="", label="当前登录账号")]
    items = [OptionItem(value="", label="当前登录账号")]
    if snapshot.accounts_effective:
        items.append(OptionItem(value="all", label="全部参与轮流的账号"))
    for account in snapshot.account_items():
        label = f"{account.name}（{account.uid}）"
        if account.issue:
            label += f" — 待处理：{account.issue}"
        items.append(OptionItem(value=account.uid, label=label))
    return items
