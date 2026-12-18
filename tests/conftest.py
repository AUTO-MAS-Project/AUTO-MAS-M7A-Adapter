"""在宿主源码与隔离配置上运行回归；本仓库源码优先于已安装 wheel。"""

from __future__ import annotations

import importlib
import os
import sys
from pathlib import Path

plugin_root = Path(__file__).resolve().parents[1]
host_root = Path(
    os.environ.get(
        "AUTO_MAS_HOST_SOURCE",
        str(
            plugin_root / "host"
            if os.getenv("GITHUB_ACTIONS") == "true"
            else plugin_root.parent / "AUTO-MAS"
        ),
    )
).resolve()
if not (host_root / "app/plugin/base/script.py").is_file():
    raise RuntimeError(
        "请通过 AUTO_MAS_HOST_SOURCE 指定已完成插件框架迁移的宿主源码目录"
    )
sys.path.insert(0, str(host_root))
importlib.import_module("tests.conftest")  # 先初始化宿主配置隔离
# 显式再导出宿主夹具；仅 import 模块不会把它们注册进本仓库的测试会话。
from tests.conftest import isolated_app_paths as isolated_app_paths  # noqa: E402
from tests.conftest import isolated_config_roots as isolated_config_roots  # noqa: E402

# 默认让工作区源码优先；CI 或本地设置 M7A_TEST_INSTALLED_WHEEL=1 时，
# 改为导入已安装的 wheel，证明打包产物本身可运行。
if (
    os.getenv("GITHUB_ACTIONS") != "true"
    and os.environ.get("M7A_TEST_INSTALLED_WHEEL") != "1"
):
    sys.path.insert(0, str(plugin_root / "src"))
sys.path.insert(0, str(plugin_root / "tests"))
