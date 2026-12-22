"""Pytest environment bootstrap for standalone CI runs without AstrBot installed."""

from __future__ import annotations

import os
import sys
from importlib.util import find_spec
from pathlib import Path
import types
from typing import Any

PLUGIN_DIR = Path(__file__).resolve().parents[1]
if str(PLUGIN_DIR) not in sys.path:
    sys.path.insert(0, str(PLUGIN_DIR))


class _StandaloneApiLogger:
    """Minimal no-op logger stub for standalone CI (never uses stdlib logging)."""

    def debug(self, _msg: Any, *_args: Any, **_kwargs: Any) -> None:
        pass

    def info(self, _msg: Any, *_args: Any, **_kwargs: Any) -> None:
        pass

    def warning(self, _msg: Any, *_args: Any, **_kwargs: Any) -> None:
        pass

    def warn(self, _msg: Any, *_args: Any, **_kwargs: Any) -> None:
        pass

    def error(self, _msg: Any, *_args: Any, **_kwargs: Any) -> None:
        pass

    def critical(self, _msg: Any, *_args: Any, **_kwargs: Any) -> None:
        pass

    def exception(self, _msg: Any, *_args: Any, **_kwargs: Any) -> None:
        pass


if os.environ.get("SOWING_REQUIRE_ASTRBOT") == "1":
    # 宿主 CI 缺少适配器或加载不完整时必须失败，避免三项测试静默跳过。
    import botpy  # noqa: F401
    from astrbot_compat import ASTRBOT_AVAILABLE

    if not ASTRBOT_AVAILABLE:
        raise RuntimeError("AstrBot 宿主接口加载失败，无法运行真实适配器测试")
elif "astrbot" not in sys.modules and find_spec("astrbot") is None:
    astrbot_pkg = types.ModuleType("astrbot")
    astrbot_pkg.__path__ = []  # type: ignore[attr-defined]
    astrbot_api_mod = types.ModuleType("astrbot.api")
    astrbot_api_mod.logger = _StandaloneApiLogger()  # type: ignore[attr-defined]
    astrbot_pkg.api = astrbot_api_mod  # type: ignore[attr-defined]
    sys.modules["astrbot"] = astrbot_pkg
    sys.modules["astrbot.api"] = astrbot_api_mod
