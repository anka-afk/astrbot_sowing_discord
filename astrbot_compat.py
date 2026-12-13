"""面向 AstrBot >= 4.28.2 的宿主兼容层与独立 CI 测试桩。

优先导入 AstrBot 公开 API（`astrbot.api`、`astrbot.api.util`），对尚无统一公开入口的内部能力
（如 `get_astrbot_temp_path`、`get_astrbot_config_path`、`MessageSession`、`AiocqhttpMessageEvent`）
按 v4.30 -> v4.28.2 顺序回退解析；对宿主管理器与事件结构的纯 Python 访问委托给 `utils.host_compat`。
当运行在未安装 `astrbot` 的独立 CI 环境时自动降级为最小协议桩。
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
import importlib.metadata
import json
import os
from pathlib import Path
import re
from typing import Any, Callable, Optional
from urllib.parse import unquote, urlparse

from astrbot.api import logger

try:
    from .utils.host_compat import (
        build_onebot_get_msg_fn,
        call_onebot_action,
        can_reload_plugin,
        defang_text_urls_for_qq_official,
        detect_platform_type,
        extract_command_tail,
        extract_event_umo,
        extract_onebot_notice,
        extract_quoted_msg_id,
        extract_sender_id,
        extract_submission_parts,
        extract_submission_parts_async,
        format_public_url_for_platform,
        get_platform_meta_pair,
        get_plugin_reload_manager,
        get_provider_id,
        get_provider_model_name,
        invoke_astrbot_llm,
        is_bot_admin,
        is_group_or_bot_admin,
        is_provider_registered,
        is_qq_official_platform,
        list_platform_instances,
        normalize_chat_node,
        provider_supports_modalities,
        reload_plugin,
        resolve_onebot_client,
        resolve_platform_adapter,
        resolve_platform_name,
        resolve_session_umo,
        stop_event_propagation,
    )
except ImportError:
    from utils.host_compat import (
        build_onebot_get_msg_fn,
        call_onebot_action,
        can_reload_plugin,
        defang_text_urls_for_qq_official,
        detect_platform_type,
        extract_command_tail,
        extract_event_umo,
        extract_onebot_notice,
        extract_quoted_msg_id,
        extract_sender_id,
        extract_submission_parts,
        extract_submission_parts_async,
        format_public_url_for_platform,
        get_platform_meta_pair,
        get_plugin_reload_manager,
        get_provider_id,
        get_provider_model_name,
        invoke_astrbot_llm,
        is_bot_admin,
        is_group_or_bot_admin,
        is_provider_registered,
        is_qq_official_platform,
        list_platform_instances,
        normalize_chat_node,
        provider_supports_modalities,
        reload_plugin,
        resolve_onebot_client,
        resolve_platform_adapter,
        resolve_platform_name,
        resolve_session_umo,
        stop_event_propagation,
    )

PLUGIN_NAME = "astrbot_sowing_discord"
PLUGIN_DISPLAY_NAME = "搬史自动化"
PLUGIN_AUTHOR = "Anka"
PLUGIN_DESC = "搬史自动化 2.0：零加群多源可插拔跨平台群聊搬史与读空气破冰插件（支持 OneBot / QQ官方Bot / TG / 微信等）"
PLUGIN_VERSION = "2.0.4"
PLUGIN_REPO = "https://github.com/anka-afk/astrbot_sowing_discord"
MIN_ASTRBOT_VERSION = ">=4.28.2"

_VERSION_RE = re.compile(r"v?(\d+)\.(\d+)(?:\.(\d+))?")


def parse_version_tuple(raw_version: str) -> tuple[int, int, int]:
    """将语义化版本号（如 `'4.30.0'`、`'v4.28.2'`）解析为 `(major, minor, patch)`。"""
    if not raw_version:
        return (0, 0, 0)
    match = _VERSION_RE.search(str(raw_version).strip())
    if not match:
        return (0, 0, 0)
    return (int(match.group(1)), int(match.group(2)), int(match.group(3) or 0))


# ---------------------------------------------------------------------------
# 1. AstrBot >= 4.28.2 宿主导入与独立 CI 环境回退桩
# ---------------------------------------------------------------------------
try:
    # 先初始化公开 API，避免通过 star_tools 触发循环导入。
    import astrbot.api  # type: ignore  # noqa: F401
    from astrbot.api import AstrBotConfig  # type: ignore
    from astrbot.api.event import AstrMessageEvent, MessageChain, filter  # type: ignore
    from astrbot.api.message_components import (  # type: ignore
        Forward,
        Image,
        Node,
        Nodes,
        Plain,
        Reply,
        Video,
    )
    from astrbot.api.platform import MessageType  # type: ignore
    from astrbot.api.star import Context, Star, StarTools  # type: ignore
    from astrbot.core.platform.message_session import MessageSession  # type: ignore
    from astrbot.core.star.filter.command import CommandFilter  # type: ignore
    from astrbot.core.star.filter.command_group import CommandGroupFilter  # type: ignore

    # v4.30.0 将路径函数与 SessionFilter 提升至公开模块 astrbot.api.util；v4.28.2 从内部模块回退。
    try:
        from astrbot.api.util import (  # type: ignore
            SessionFilter,
            get_astrbot_data_path,
            get_astrbot_plugin_data_path,
        )
    except ImportError:
        from astrbot.core.utils.astrbot_path import (  # type: ignore
            get_astrbot_data_path,
            get_astrbot_plugin_data_path,
        )
        from astrbot.core.utils.session_waiter import SessionFilter  # type: ignore

    from astrbot.core.utils.astrbot_path import (  # type: ignore
        get_astrbot_config_path,
        get_astrbot_temp_path,
    )

    ASTRBOT_AVAILABLE = True
except ImportError:
    ASTRBOT_AVAILABLE = False
    AstrBotConfig = dict  # type: ignore[misc,assignment]
    AstrMessageEvent = Any  # type: ignore[misc,assignment]
    Context = Any  # type: ignore[misc,assignment]
    CommandFilter = Any  # type: ignore[misc,assignment]
    CommandGroupFilter = Any  # type: ignore[misc,assignment]
    SessionFilter = Any  # type: ignore[misc,assignment]

    class MessageType:  # type: ignore[no-redef]
        GROUP_MESSAGE = "GroupMessage"
        FRIEND_MESSAGE = "FriendMessage"
        OTHER_MESSAGE = "OtherMessage"

    class _CompatFilter:
        class EventMessageType:
            GROUP_MESSAGE = "group"
            PRIVATE_MESSAGE = "private"
            OTHER_MESSAGE = "other"
            ALL = "all"

        class PlatformAdapterType:
            AIOCQHTTP = "aiocqhttp"
            ALL = "all"

        class PermissionType:
            ADMIN = "admin"
            MEMBER = "member"

        @staticmethod
        def command(*_args: Any, **_kwargs: Any):
            return lambda fn: fn

        @staticmethod
        def command_group(*_args: Any, **_kwargs: Any):
            return lambda fn: fn

        @staticmethod
        def event_message_type(*_args: Any, **_kwargs: Any):
            return lambda fn: fn

        @staticmethod
        def platform_adapter_type(*_args: Any, **_kwargs: Any):
            return lambda fn: fn

        @staticmethod
        def permission_type(*_args: Any, **_kwargs: Any):
            return lambda fn: fn

        @staticmethod
        def on_astrbot_loaded(*_args: Any, **_kwargs: Any):
            return lambda fn: fn

        @staticmethod
        def after_message_sent(*_args: Any, **_kwargs: Any):
            return lambda fn: fn

        @staticmethod
        def regex(*_args: Any, **_kwargs: Any):
            return lambda fn: fn

    filter = _CompatFilter()  # type: ignore[assignment]

    class Star:  # type: ignore[no-redef]
        def __init__(self, context: Any = None, config: Any = None) -> None:
            self.context = context
            self.logger = logger

        async def initialize(self) -> None:
            pass

        async def terminate(self) -> None:
            pass

    @dataclass
    class MessageSession:  # type: ignore[no-redef]
        platform_id: str
        message_type: str
        session_id: str

        @classmethod
        def from_str(cls, umo: str) -> "MessageSession":
            parts = umo.split(":", 2)
            if len(parts) != 3:
                raise ValueError(f"Invalid session string: {umo!r}")
            return cls(parts[0], parts[1], parts[2])

        def __str__(self) -> str:
            return f"{self.platform_id}:{self.message_type}:{self.session_id}"

    @dataclass
    class Plain:  # type: ignore[no-redef]
        text: str
        type: str = "Plain"

    @dataclass
    class Image:  # type: ignore[no-redef]
        file: str = ""
        url: str = ""
        path: str = ""
        type: str = "Image"

        @classmethod
        def fromURL(cls, url: str, **_kwargs: Any) -> "Image":
            return cls(file=url, url=url)

        @classmethod
        def fromFileSystem(cls, path: str | Path, **_kwargs: Any) -> "Image":
            p = str(path)
            return cls(file=p, path=p)

    @dataclass
    class Video:  # type: ignore[no-redef]
        file: str = ""
        url: str = ""
        type: str = "Video"

    @dataclass
    class Reply:  # type: ignore[no-redef]
        id: str | int = ""
        chain: list[Any] = field(default_factory=list)
        sender_id: str | int = ""
        sender_nickname: str = ""
        message_str: str = ""
        type: str = "Reply"

    @dataclass
    class Forward:  # type: ignore[no-redef]
        id: str = ""
        type: str = "Forward"

    @dataclass
    class Node:  # type: ignore[no-redef]
        content: list[Any] = field(default_factory=list)
        name: str = ""
        uin: str = "0"
        type: str = "Node"

    @dataclass
    class Nodes:  # type: ignore[no-redef]
        nodes: list[Node] = field(default_factory=list)
        type: str = "Nodes"

    @dataclass
    class MessageChain:  # type: ignore[no-redef]
        chain: list[Any] = field(default_factory=list)
        use_t2i_: Optional[bool] = None
        use_markdown_: Optional[bool] = None
        type: Optional[str] = None

        def message(self, text: str) -> "MessageChain":
            self.chain.append(Plain(text))
            return self

        def url_image(self, url: str) -> "MessageChain":
            self.chain.append(build_url_image(url))
            return self

        def file_image(self, path: str) -> "MessageChain":
            self.chain.append(build_file_image(path))
            return self

    def get_astrbot_data_path() -> str:
        return str((Path.cwd() / ".data").resolve())

    def get_astrbot_plugin_data_path() -> str:
        return str((Path.cwd() / ".data" / "plugin_data").resolve())

    def get_astrbot_config_path() -> str:
        return str((Path.cwd() / ".data" / "config").resolve())

    def get_astrbot_temp_path() -> str:
        return str((Path.cwd() / ".data" / "temp").resolve())

    class StarTools:  # type: ignore[no-redef]
        @staticmethod
        def get_data_dir(plugin_name: str = PLUGIN_NAME) -> Path:
            target = Path(get_astrbot_plugin_data_path()) / plugin_name
            target.mkdir(parents=True, exist_ok=True)
            return target


ASTRBOT_VERSION = ""
if ASTRBOT_AVAILABLE:
    for _loader in (
        lambda: __import__(
            "astrbot.api.util", fromlist=["get_astrbot_version"]
        ).get_astrbot_version(),
        lambda: __import__(
            "astrbot.core.config.default", fromlist=["VERSION"]
        ).VERSION,
        lambda: getattr(__import__("astrbot"), "__version__", ""),
        lambda: importlib.metadata.version("AstrBot"),
    ):
        try:
            _ver = str(_loader() or "").strip()
            if _ver:
                ASTRBOT_VERSION = _ver
                break
        except Exception:
            continue


# ---------------------------------------------------------------------------
# 2. 宿主注册表、路径解析与配置预迁移辅助
# ---------------------------------------------------------------------------
def get_star_handlers_registry() -> Any:
    """加载 AstrBot 共享处理器注册表（不可用时返回 None）。"""
    if not ASTRBOT_AVAILABLE:
        return None
    from astrbot.core.star.star_handler import star_handlers_registry

    return star_handlers_registry


def is_aiocqhttp_message_event(event: Any) -> bool:
    """检查事件是否来自 AstrBot 的 `aiocqhttp`（OneBot v11）平台适配器。"""
    get_pname = getattr(event, "get_platform_name", None)
    if not callable(get_pname) or get_pname() != "aiocqhttp":
        return False
    try:
        from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event import (
            AiocqhttpMessageEvent,
        )
    except ImportError:
        return False
    return isinstance(event, AiocqhttpMessageEvent)


def is_qq_official_message_event(event: Any) -> bool:
    """检查事件是否来自 AstrBot 的 `qq_official` 或 `qq_official_webhook` 平台适配器。"""
    if event is None or not callable(getattr(event, "send", None)):
        return False
    pname = detect_platform_type("", event=event)
    if not is_qq_official_platform(pname):
        return False
    if not ASTRBOT_AVAILABLE:
        return True
    try:
        from astrbot.core.platform.sources.qqofficial.qqofficial_message_event import (
            QQOfficialMessageEvent,
        )

        if isinstance(event, QQOfficialMessageEvent):
            return True
    except ImportError:
        pass
    try:
        from astrbot.core.platform.sources.qqofficial_webhook.qo_webhook_event import (
            QQOfficialWebhookMessageEvent,
        )

        if isinstance(event, QQOfficialWebhookMessageEvent):
            return True
    except ImportError:
        pass
    # 兼容轻量测试替身事件
    return not type(event).__module__.startswith("astrbot.")


async def send_via_qq_official_event(event: Any, chain: Any) -> None:
    """复用触发指令的 QQ 官方机器人事件上下文被动回复（零主动推送配额消耗，保护 send_buffer）。"""
    if hasattr(chain, "use_markdown_"):
        chain.use_markdown_ = False

    lock = None
    get_extra = getattr(event, "get_extra", None)
    set_extra = getattr(event, "set_extra", None)
    if callable(get_extra) and callable(set_extra):
        try:
            lock = get_extra("_sowing_qq_official_send_lock")
        except TypeError:
            lock = None
        if not isinstance(lock, asyncio.Lock):
            lock = asyncio.Lock()
            try:
                set_extra("_sowing_qq_official_send_lock", lock)
            except Exception:
                pass

    async def _do_send() -> None:
        has_buffer = hasattr(event, "send_buffer")
        buffered = getattr(event, "send_buffer", None)
        try:
            await event.send(chain)
        finally:
            if has_buffer:
                event.send_buffer = buffered

    if isinstance(lock, asyncio.Lock):
        async with lock:
            await _do_send()
    else:
        await _do_send()


def resolve_plugin_data_dir(
    plugin_name: str = PLUGIN_NAME,
    explicit_data_dir: Optional[str | Path] = None,
) -> Path:
    """解析并确保插件持久化数据目录存在。"""
    if explicit_data_dir is not None:
        target = Path(explicit_data_dir)
        target.mkdir(parents=True, exist_ok=True)
        return target

    if ASTRBOT_AVAILABLE:
        try:
            target = Path(StarTools.get_data_dir(plugin_name))
            target.mkdir(parents=True, exist_ok=True)
            return target
        except Exception:
            target = Path(get_astrbot_plugin_data_path()) / plugin_name
            target.mkdir(parents=True, exist_ok=True)
            return target

    target = Path.cwd() / ".data" / plugin_name
    target.mkdir(parents=True, exist_ok=True)
    return target


def resolve_astrbot_config_dir() -> Optional[Path]:
    """解析 AstrBot 的 `data/config/` 目录路径。"""
    if not ASTRBOT_AVAILABLE:
        return None
    try:
        raw = get_astrbot_config_path()
        if raw:
            return Path(raw).resolve()
    except Exception:
        pass
    return None


def resolve_astrbot_temp_dirs() -> list[Path]:
    """返回 AstrBot 托管的临时媒体目录列表（`data/temp/`）。

    在 AstrBot v4.30+ 中，`PreProcessStage._normalize_image_component()` 会在插件处理器执行前
    将消息及引用链 `Reply.chain` 中的远程图片预先落盘至 `get_astrbot_temp_path()`，并将
    `Image.url` / `Image.file` / `Image.path` 覆写为该本地路径；仅放行此受控临时目录即可在
    保留 LFI 防护边界的同时无缝兼容 v4.28.2 与 v4.30+ 的 `/投稿` 图片提取。
    """
    if not ASTRBOT_AVAILABLE:
        return []
    try:
        tp = get_astrbot_temp_path()
        if tp:
            p = Path(tp)
            p.mkdir(parents=True, exist_ok=True)
            return [p.resolve()]
    except Exception:
        pass
    return []


_PRE_MIGRATION_REPORTS: dict[str, Any] = {}


def pre_migrate_disk_config_if_needed(
    *,
    plugin_name: str = PLUGIN_NAME,
    config_file: Optional[str | Path] = None,
    data_dir: Optional[str | Path] = None,
    migrate_fn: Optional[
        Callable[[dict[str, Any], Path], tuple[dict[str, Any], Any]]
    ] = None,
    detect_fn: Optional[Callable[[Mapping[str, Any]], bool]] = None,
) -> Optional[Any]:
    """在 `AstrBotConfig.__init__` 裁剪未知键之前预先迁移磁盘上的 v1 配置文件。

    `PluginManager.load()` 会先导入插件 `main.py`，紧接着实例化 `AstrBotConfig(..., schema=...)`；
    其 `check_config_integrity()` 会立即剔除 `_conf_schema.json` 中不存在的旧版 `banshi_*` 键并写回磁盘。
    在模块导入阶段完成 `utf-8-sig` 预迁移可确保旧版配置无损升级并生成 `config.v1.bak.json`。
    """
    if migrate_fn is None or detect_fn is None:
        try:
            from .migration import detect_v1_config, migrate_v1_to_v2
        except ImportError:
            from migration import detect_v1_config, migrate_v1_to_v2
        migrate_fn = migrate_fn or migrate_v1_to_v2
        detect_fn = detect_fn or detect_v1_config

    if config_file is not None:
        cfg_path = Path(config_file)
    else:
        cfg_dir = resolve_astrbot_config_dir()
        if cfg_dir is None:
            return None
        cfg_path = cfg_dir / f"{plugin_name}_config.json"

    if not cfg_path.is_file():
        return None

    try:
        raw_text = cfg_path.read_text(encoding="utf-8-sig")
        raw_conf = json.loads(raw_text)
    except Exception as exc:
        logger.warning(
            "Failed to inspect plugin config %s for v1 migration: %s", cfg_path, exc
        )
        return None

    if not isinstance(raw_conf, dict) or not detect_fn(raw_conf):
        return None

    resolved_data_dir = resolve_plugin_data_dir(plugin_name, explicit_data_dir=data_dir)
    try:
        migrated_cfg, report = migrate_fn(raw_conf, resolved_data_dir)
        tmp_path = cfg_path.with_suffix(cfg_path.suffix + ".migrating.tmp")
        tmp_path.write_text(
            json.dumps(migrated_cfg, ensure_ascii=False, indent=2),
            encoding="utf-8-sig",
        )
        os.replace(tmp_path, cfg_path)
        _PRE_MIGRATION_REPORTS[str(cfg_path.resolve())] = report
        _PRE_MIGRATION_REPORTS[plugin_name] = report
        return report
    except Exception as exc:
        logger.warning(
            "Pre-migration of on-disk config %s failed: %s", cfg_path, exc
        )
        return None


def consume_cached_migration_report(
    config_obj: Any = None,
    plugin_name: str = PLUGIN_NAME,
) -> Optional[Any]:
    """取出与当前配置文件或插件名匹配的预迁移报告。"""
    cfg_path = getattr(config_obj, "config_path", None)
    if cfg_path:
        try:
            key = str(Path(cfg_path).resolve())
            if key in _PRE_MIGRATION_REPORTS:
                return _PRE_MIGRATION_REPORTS.pop(key)
        except OSError:
            pass
    return _PRE_MIGRATION_REPORTS.pop(plugin_name, None)


def save_plugin_config(config_obj: Any, updated_cfg: Mapping[str, Any]) -> bool:
    """将更新后的字典写回 `AstrBotConfig` 并持久化。"""
    if config_obj is None or not hasattr(config_obj, "save_config"):
        return False
    try:
        if hasattr(config_obj, "clear") and hasattr(config_obj, "update"):
            config_obj.clear()
            config_obj.update(dict(updated_cfg))
        config_obj.save_config()
        return True
    except TypeError:
        try:
            config_obj.save_config(dict(updated_cfg))
            return True
        except Exception as exc:
            logger.warning("Failed to save AstrBotConfig via fallback: %s", exc)
            return False
    except Exception as exc:
        logger.warning("Failed to save AstrBotConfig: %s", exc)
        return False


# ---------------------------------------------------------------------------
# 3. 消息组件构造与主动发送适配
# ---------------------------------------------------------------------------
def build_url_image(url: str) -> Any:
    """构造同时具备 `.file` 与 `.url` 属性的外链图片组件。"""
    try:
        img = Image.fromURL(url, url=url)
    except TypeError:
        img = Image.fromURL(url)
    if not getattr(img, "url", None):
        try:
            img.url = url
        except Exception:
            pass
    return img


def build_file_image(path: str | Path) -> Any:
    """构造本地文件图片组件。"""
    return Image.fromFileSystem(str(path))


def extract_image_local_path(comp: Any) -> Optional[Path]:
    """从 AstrBot `Image` 组件提取本地文件 `Path`（兼容 `.path` 与 `file://` URI）。"""
    raw_path = getattr(comp, "path", None)
    if raw_path and isinstance(raw_path, str):
        return Path(raw_path)
    raw_file = str(getattr(comp, "file", "") or "").strip()
    if not raw_file:
        return None
    if raw_file.lower().startswith("file://"):
        parsed = urlparse(raw_file)
        decoded = unquote(parsed.path or "")
        if (
            os.name == "nt"
            and len(decoded) >= 3
            and decoded[0] == "/"
            and decoded[2] == ":"
        ):
            decoded = decoded[1:]
        return Path(decoded)
    if not raw_file.lower().startswith(("http://", "https://", "base64://", "data:")):
        return Path(raw_file)
    return None


async def send_message_compat(
    context: Any,
    group_umo: str,
    chain: Any,
) -> Any:
    """通过宿主发送 `MessageChain`，并在 OneBot 群聊中保留真实 `message_id` 回执。

    `context.send_message` 仅返回布尔值，会丢弃下游适配器生成的消息 ID；
    当目标平台解析为 `aiocqhttp` 群聊且可获取 `CQHttp` 客户端时，优先使用宿主同款
    `AiocqhttpMessageEvent._parse_onebot_json` 序列化并调用 `send_group_msg`，从而支持
    后续 `/烂史` 举报、引用关键词反馈与表情贴纸回流精确匹配 `bot_msg_id`。
    """
    if context is None:
        raise RuntimeError("No AstrBot context configured")

    resolved_umo = resolve_session_umo(group_umo, context=context)
    platform_name = detect_platform_type(resolved_umo, context=context)

    if platform_name == "aiocqhttp" and ":GroupMessage:" in resolved_umo:
        group_id_raw = resolved_umo.rsplit(":", 1)[-1].split("_")[-1].strip()
        client = resolve_onebot_client(context=context, group_umo=resolved_umo)
        if client is not None and group_id_raw.isdigit():
            try:
                from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event import (
                    AiocqhttpMessageEvent,
                )

                segments = await AiocqhttpMessageEvent._parse_onebot_json(chain)
                if segments:
                    return await call_onebot_action(
                        client,
                        "send_group_msg",
                        group_id=int(group_id_raw),
                        message=segments,
                    )
            except ImportError:
                pass
            except Exception as exc:
                logger.debug(
                    "Direct OneBot send_group_msg failed (%s); falling back to context.send_message",
                    exc,
                )

    if is_qq_official_platform(platform_name) and hasattr(chain, "use_markdown_"):
        chain.use_markdown_ = False

    send_fn = getattr(context, "send_message", None)
    if not callable(send_fn):
        raise RuntimeError("AstrBot context does not provide send_message()")

    res = await send_fn(resolved_umo, chain)
    if res is False:
        raise RuntimeError(
            f"No active AstrBot platform adapter matched session {resolved_umo!r}"
        )
    return res


__all__ = [
    "ASTRBOT_AVAILABLE",
    "ASTRBOT_VERSION",
    "AstrBotConfig",
    "AstrMessageEvent",
    "CommandFilter",
    "CommandGroupFilter",
    "Context",
    "Forward",
    "Image",
    "MIN_ASTRBOT_VERSION",
    "MessageChain",
    "MessageSession",
    "MessageType",
    "Node",
    "Nodes",
    "PLUGIN_AUTHOR",
    "PLUGIN_DESC",
    "PLUGIN_DISPLAY_NAME",
    "PLUGIN_NAME",
    "PLUGIN_REPO",
    "PLUGIN_VERSION",
    "Plain",
    "Reply",
    "SessionFilter",
    "Star",
    "StarTools",
    "Video",
    "build_file_image",
    "build_onebot_get_msg_fn",
    "build_url_image",
    "call_onebot_action",
    "can_reload_plugin",
    "consume_cached_migration_report",
    "defang_text_urls_for_qq_official",
    "detect_platform_type",
    "extract_command_tail",
    "extract_event_umo",
    "extract_image_local_path",
    "extract_onebot_notice",
    "extract_quoted_msg_id",
    "extract_sender_id",
    "extract_submission_parts",
    "extract_submission_parts_async",
    "filter",
    "format_public_url_for_platform",
    "get_astrbot_config_path",
    "get_astrbot_data_path",
    "get_astrbot_plugin_data_path",
    "get_astrbot_temp_path",
    "get_platform_meta_pair",
    "get_plugin_reload_manager",
    "get_provider_id",
    "get_provider_model_name",
    "get_star_handlers_registry",
    "invoke_astrbot_llm",
    "is_aiocqhttp_message_event",
    "is_bot_admin",
    "is_group_or_bot_admin",
    "is_provider_registered",
    "is_qq_official_message_event",
    "is_qq_official_platform",
    "list_platform_instances",
    "logger",
    "normalize_chat_node",
    "parse_version_tuple",
    "pre_migrate_disk_config_if_needed",
    "provider_supports_modalities",
    "reload_plugin",
    "resolve_astrbot_config_dir",
    "resolve_astrbot_temp_dirs",
    "resolve_onebot_client",
    "resolve_platform_adapter",
    "resolve_platform_name",
    "resolve_plugin_data_dir",
    "resolve_session_umo",
    "save_plugin_config",
    "send_message_compat",
    "send_via_qq_official_event",
    "stop_event_propagation",
]
