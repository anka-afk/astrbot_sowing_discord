"""不依赖 `astrbot.core` 的纯 Python 宿主对象与事件结构适配辅助函数。

将对宿主管理器、提供方元数据、平台实例、OneBot 客户端与消息组件结构的只读访问收口到本模块，
确保纯业务模块可在不导入 `astrbot.core` 或不直接触碰宿主私有字段的情况下复用同一套兼容逻辑。
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
import inspect
import re
from typing import Any, Callable, Optional

__all__ = [
    "build_onebot_get_msg_fn",
    "call_onebot_action",
    "can_reload_plugin",
    "defang_text_urls_for_qq_official",
    "detect_platform_type",
    "extract_command_tail",
    "extract_event_umo",
    "extract_onebot_notice",
    "extract_quoted_msg_id",
    "extract_sender_id",
    "extract_submission_parts",
    "extract_submission_parts_async",
    "format_public_url_for_platform",
    "get_platform_meta_pair",
    "get_plugin_reload_manager",
    "get_provider_id",
    "get_provider_model_name",
    "invoke_astrbot_llm",
    "is_bot_admin",
    "is_group_or_bot_admin",
    "is_provider_registered",
    "is_qq_official_platform",
    "list_platform_instances",
    "normalize_chat_node",
    "provider_supports_modalities",
    "reload_plugin",
    "resolve_onebot_client",
    "resolve_platform_adapter",
    "resolve_platform_name",
    "resolve_session_umo",
    "stop_event_propagation",
]

_DEFAULT_MODEL_CONFIG_KEYS = ("model", "model_name", "chat_model")
_LEADING_AT_RE = re.compile(r"^(?:(?:<qqbot-at-[^>]+/>|<@!?[^>]+>|@\S+)\s*)+")
_COMMON_WAKE_PREFIXES = ("/", "!", "！", ".", "。", "#", "~")
_HEX_OPENID_RE = re.compile(r"^[0-9A-Fa-f]{24,64}$")
_TEXT_URL_RE = re.compile(r"https?://([A-Za-z0-9.-]+)(/[^\s]*)?", re.IGNORECASE)
_QQ_GUILD_ADMIN_ROLE_IDS = frozenset({"2", "4", "5"})


# ---------------------------------------------------------------------------
# 1. 提供方与插件重载管理器只读适配（对齐 meme_manager.backend.host_compat）
# ---------------------------------------------------------------------------
def is_provider_registered(context: Any, provider_id: str) -> bool | None:
    """检查指定提供方是否已注册到宿主实例表。

    Args:
        context: AstrBot 插件上下文。
        provider_id: 待查询的提供方 ID。

    Returns:
        宿主暴露实例表时返回该提供方是否已注册（空 ID 返回 False）；
        若当前宿主不暴露该内部表则返回 None。
    """
    if context is None:
        return None
    provider_manager = getattr(context, "provider_manager", None)
    inst_map = getattr(provider_manager, "inst_map", None)
    if not isinstance(inst_map, Mapping):
        return None
    if not isinstance(provider_id, str) or not provider_id.strip():
        return False
    return provider_id in inst_map


def provider_supports_modalities(
    provider: Any,
    required: str | Collection[str],
    *,
    default_when_undeclared: bool = True,
) -> bool:
    """检查提供方声明的模态是否满足全部要求。"""
    if provider is None:
        return default_when_undeclared

    modalities = getattr(provider, "modalities", None)
    if not isinstance(modalities, (list, tuple, set, frozenset)) or not modalities:
        provider_config = getattr(provider, "provider_config", None)
        modalities = (
            provider_config.get("modalities")
            if isinstance(provider_config, Mapping)
            else None
        )
    if not isinstance(modalities, (list, tuple, set, frozenset)) or not modalities:
        return default_when_undeclared

    available = {
        normalized
        for item in modalities
        if (normalized := str(item or "").strip().lower())
    }
    if not available:
        return default_when_undeclared

    required_items = (required,) if isinstance(required, str) else required
    return all(str(item or "").strip().lower() in available for item in required_items)


def get_provider_id(provider: Any) -> str:
    """提取提供方的唯一标识。"""
    if provider is None:
        return ""
    meta = getattr(provider, "meta", None)
    if callable(meta):
        try:
            value = getattr(meta(), "id", "")
            if isinstance(value, str) and value.strip():
                return value.strip()
        except Exception:
            pass
    direct_id = getattr(provider, "id", None)
    if isinstance(direct_id, str) and direct_id.strip():
        return direct_id.strip()
    provider_config = getattr(provider, "provider_config", None)
    if isinstance(provider_config, Mapping):
        value = provider_config.get("id")
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def get_provider_model_name(
    provider: Any,
    *,
    config_keys: tuple[str, ...] = _DEFAULT_MODEL_CONFIG_KEYS,
) -> str:
    """提取提供方的模型名称。"""
    if provider is None:
        return ""

    meta = getattr(provider, "meta", None)
    if callable(meta):
        try:
            model = getattr(meta(), "model", "")
            if isinstance(model, str) and model.strip():
                return model.strip()
        except Exception:
            pass
    direct_model = getattr(provider, "model", None)
    if isinstance(direct_model, str) and direct_model.strip():
        return direct_model.strip()

    provider_config = getattr(provider, "provider_config", None)
    if isinstance(provider_config, Mapping):
        for key in config_keys:
            value = provider_config.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
    return ""


def get_plugin_reload_manager(context: Any) -> Any:
    """读取宿主提供的插件重载管理器（若可用）。"""
    if context is None:
        return None
    manager = getattr(context, "_star_manager", None)
    if manager is not None and callable(getattr(manager, "reload", None)):
        return manager
    return None


def can_reload_plugin(context: Any) -> bool:
    """判断当前宿主是否支持插件原地重载。"""
    return get_plugin_reload_manager(context) is not None


async def reload_plugin(context: Any, plugin_name: str) -> bool:
    """通过宿主重载管理器重载指定插件。

    同时兼容返回 `(success, error)` 元组与直接返回布尔值的重载实现。
    """
    manager = get_plugin_reload_manager(context)
    if manager is None:
        return False
    result = await manager.reload(plugin_name)
    if isinstance(result, tuple):
        return bool(result[0]) if result else False
    return bool(result)


# ---------------------------------------------------------------------------
# 2. 平台实例、会话 UMO 路由与 OneBot 客户端调用适配（AstrBot >= 4.28.2）
# ---------------------------------------------------------------------------
def list_platform_instances(context: Any) -> list[Any]:
    """读取宿主当前活跃的平台适配器实例列表。"""
    if context is None:
        return []
    platform_manager = getattr(context, "platform_manager", None)
    if platform_manager is None:
        return []

    get_insts = getattr(platform_manager, "get_insts", None)
    if callable(get_insts):
        try:
            platforms = get_insts()
            if isinstance(platforms, (list, tuple)):
                return list(platforms)
        except Exception:
            pass

    platforms = getattr(platform_manager, "platform_insts", None)
    if isinstance(platforms, (list, tuple)):
        return list(platforms)
    return []


def get_platform_meta_pair(platform: Any) -> tuple[str, str]:
    """提取平台实例的 `(platform_id, adapter_name)` 元数据对。"""
    if platform is None:
        return ("", "")
    meta_fn = getattr(platform, "meta", None)
    if callable(meta_fn):
        try:
            meta = meta_fn()
        except Exception:
            return ("", "")
    else:
        meta = getattr(platform, "metadata", None)
    if meta is None:
        return ("", "")
    name = str(getattr(meta, "name", "") or "").strip()
    pid = str(getattr(meta, "id", "") or name).strip()
    return (pid, name)


def resolve_platform_name(context: Any, platform_id: str) -> str:
    """根据平台实例 ID（或会话 UMO）从宿主解析平台适配器类型名称。

    优先调用公开的 `context.get_platform_inst(platform_id)`，不可用时再回退到
    `platform_manager.get_insts()` 与 `platform_manager.platform_insts`。

    Args:
        context: AstrBot 插件上下文。
        platform_id: 目标平台实例 ID 或 `unified_msg_origin`。

    Returns:
        对应的平台适配器类型名称；未在宿主中找到时返回空字符串。
    """
    if context is None or not platform_id:
        return ""

    target_id = (
        platform_id.split(":", 1)[0].strip()
        if ":" in platform_id
        else platform_id.strip()
    )
    if not target_id:
        return ""

    get_platform_inst = getattr(context, "get_platform_inst", None)
    if callable(get_platform_inst):
        try:
            platform = get_platform_inst(target_id)
        except Exception:
            platform = None
        if platform is not None:
            _, name = get_platform_meta_pair(platform)
            if name:
                return name

    for platform in list_platform_instances(context):
        pid, name = get_platform_meta_pair(platform)
        if pid == target_id and name:
            return name
    return ""


def detect_platform_type(
    group_umo: str,
    context: Any = None,
    event: Any = None,
) -> str:
    """解析目标群会话的小写标准适配器类型名称（支持离线 UMO 前缀回退）。

    在 AstrBot >= 4.28.2 中，`unified_msg_origin` 前缀为用户自定义的 `platform_id`
    （例如 `qq_napcat:GroupMessage:12345` 或 `wx_work_1:GroupMessage:room1`）。
    本函数优先从 `event` 或 `context` 解析真实适配器类型名，离线测试时回退为 UMO 前缀。
    """
    if event is not None:
        get_pname = getattr(event, "get_platform_name", None)
        if callable(get_pname):
            try:
                pname = str(get_pname() or "").strip().lower()
                if pname:
                    return pname
            except Exception:
                pass

    resolved = resolve_platform_name(context, group_umo)
    if resolved:
        return resolved.lower()

    if ":" in group_umo:
        return group_umo.split(":", 1)[0].strip().lower()
    clean_umo = group_umo.strip()
    if clean_umo.isdigit():
        return "aiocqhttp"
    if _HEX_OPENID_RE.match(clean_umo) and not clean_umo.isdigit():
        return "qq_official"
    return "unknown"


def is_qq_official_platform(platform_name: str) -> bool:
    """判断平台类型名称是否属于 QQ 官方机器人适配器（WebSocket 或 Webhook）。"""
    return bool(
        platform_name and platform_name.strip().lower().startswith("qq_official")
    )


def defang_text_urls_for_qq_official(text: str) -> str:
    """将文本中的直连 HTTP(S) URL 转为无协议圆点脱敏形式，避免未加白官方 Bot 发送被拒。"""
    if not text:
        return text

    def _repl(match: re.Match[str]) -> str:
        host = match.group(1).replace(".", "(.)")
        path = match.group(2) or ""
        return f"{host}{path}"

    return _TEXT_URL_RE.sub(_repl, text)


def format_public_url_for_platform(url: str, platform_name: str = "") -> str:
    """按目标平台格式化展示用网址：QQ 官方机器人自动脱敏域名圆点，其余平台保留原链接。"""
    if is_qq_official_platform(platform_name):
        return defang_text_urls_for_qq_official(url)
    return url


def resolve_platform_adapter(
    context: Any,
    group_umo: str = "",
    adapter_name: str = "aiocqhttp",
) -> Any:
    """根据会话 UMO 或适配器类型名解析对应的平台适配器实例（兼容多实例部署）。"""
    if context is None:
        return None

    umo_prefix = group_umo.split(":", 1)[0].strip() if ":" in group_umo else ""
    target_type = (adapter_name or "").strip().lower()

    get_platform_inst = getattr(context, "get_platform_inst", None)
    if umo_prefix and callable(get_platform_inst):
        try:
            plat = get_platform_inst(umo_prefix)
        except Exception:
            plat = None
        if plat is not None:
            _, p_name = get_platform_meta_pair(plat)
            if not target_type or not p_name or p_name.lower() == target_type:
                return plat

    insts = list_platform_instances(context)
    if not insts:
        return None

    if umo_prefix:
        for plat in insts:
            p_id, p_name = get_platform_meta_pair(plat)
            if p_id == umo_prefix and (not target_type or p_name.lower() == target_type):
                return plat
        for plat in insts:
            _, p_name = get_platform_meta_pair(plat)
            if p_name.lower() == umo_prefix.lower() and (
                not target_type or p_name.lower() == target_type
            ):
                return plat

    if target_type:
        for plat in insts:
            _, p_name = get_platform_meta_pair(plat)
            if p_name.lower() == target_type:
                return plat
    return None


def resolve_session_umo(
    target: str,
    context: Any = None,
    default_message_type: str = "GroupMessage",
) -> str:
    """将裸群号或旧式 `<adapter_name>:GroupMessage:<id>` 归一化为当前宿主的会话 UMO。"""
    clean = (target or "").strip()
    if not clean:
        return ""

    insts = list_platform_instances(context)

    if ":" not in clean:
        looks_like_qq_openid = bool(_HEX_OPENID_RE.match(clean) and not clean.isdigit())
        adapter_order = (
            ("qq_official", "qq_official_webhook", "aiocqhttp")
            if looks_like_qq_openid
            else ("aiocqhttp", "qq_official", "qq_official_webhook")
        )
        chosen = None
        for candidate_adapter in adapter_order:
            chosen = resolve_platform_adapter(context, adapter_name=candidate_adapter)
            if chosen is not None:
                break
        if chosen is None and len(insts) == 1:
            chosen = insts[0]
        if chosen is not None:
            p_id, p_name = get_platform_meta_pair(chosen)
            prefix = p_id or p_name
            if prefix:
                return f"{prefix}:{default_message_type}:{clean}"
        default_prefix = "qq_official" if looks_like_qq_openid else "aiocqhttp"
        return f"{default_prefix}:{default_message_type}:{clean}"

    parts = clean.split(":", 2)
    if len(parts) != 3 or not insts:
        return clean

    prefix, msg_type, session_id = parts[0].strip(), parts[1].strip(), parts[2].strip()
    if any(get_platform_meta_pair(p)[0] == prefix for p in insts):
        return clean
    for plat in insts:
        p_id, p_name = get_platform_meta_pair(plat)
        if p_name.lower() == prefix.lower() and p_id:
            return f"{p_id}:{msg_type}:{session_id}"
    return clean


def resolve_onebot_client(
    context: Any = None,
    group_umo: str = "",
    event: Any = None,
) -> Any:
    """从事件或宿主上下文解析底层 OneBot (`CQHttp`) 客户端实例。"""
    if event is not None:
        bot = getattr(event, "bot", None)
        if bot is not None:
            return bot
    plat = resolve_platform_adapter(context, group_umo=group_umo, adapter_name="aiocqhttp")
    if plat is None:
        return None
    get_client = getattr(plat, "get_client", None)
    if callable(get_client):
        try:
            client = get_client()
            if client is not None:
                return client
        except Exception:
            pass
    return getattr(plat, "bot", None)


async def call_onebot_action(client: Any, action: str, **params: Any) -> Any:
    """跨 `CQHttp.call_action`、`.api.call_action` 与同名方法调用 OneBot v11 RPC。"""
    if client is None:
        raise RuntimeError("OneBot client is None")

    api_obj = getattr(client, "api", None)
    api_call = getattr(api_obj, "call_action", None) if api_obj is not None else None
    direct_call = getattr(client, "call_action", None)

    if callable(direct_call):
        res = direct_call(action, **params)
        return await res if inspect.isawaitable(res) else res
    if callable(api_call):
        res = api_call(action, **params)
        return await res if inspect.isawaitable(res) else res

    method = getattr(client, action, None)
    if callable(method):
        res = method(**params)
        return await res if inspect.isawaitable(res) else res

    raise RuntimeError(
        f"OneBot client {type(client).__name__} does not support action {action}"
    )


def build_onebot_get_msg_fn(
    context: Any = None,
    group_umo: str = "",
    event: Any = None,
) -> Optional[Callable[[str], Any]]:
    """构造绑定当前会话 OneBot 实例的异步 `get_msg(message_id)` 查询函数。"""
    client = resolve_onebot_client(context=context, group_umo=group_umo, event=event)
    if client is None:
        return None

    self_id = ""
    if event is not None and callable(getattr(event, "get_self_id", None)):
        try:
            self_id = str(event.get_self_id() or "").strip()
        except Exception:
            self_id = ""

    async def _get_msg(message_id: str) -> Optional[dict[str, Any]]:
        mid: int | str = (
            int(message_id)
            if str(message_id).lstrip("-").isdigit()
            else str(message_id)
        )
        kwargs: dict[str, Any] = {"message_id": mid}
        if self_id:
            kwargs["self_id"] = int(self_id) if self_id.isdigit() else self_id
        try:
            res = await call_onebot_action(client, "get_msg", **kwargs)
        except TypeError:
            kwargs.pop("self_id", None)
            res = await call_onebot_action(client, "get_msg", **kwargs)
        return res if isinstance(res, dict) else None

    return _get_msg


# ---------------------------------------------------------------------------
# 3. 宿主聊天模型调用适配（AstrBot >= 4.28.2 公开接口 + 单测桩回退）
# ---------------------------------------------------------------------------
def _extract_llm_text(resp: Any) -> Optional[str]:
    if resp is None:
        return None
    if isinstance(resp, str):
        return resp or None
    text = getattr(resp, "completion_text", None)
    if isinstance(text, str) and text.strip():
        return text
    rc = getattr(resp, "result_chain", None)
    if rc is not None and callable(getattr(rc, "get_plain_text", None)):
        try:
            plain = str(rc.get_plain_text() or "").strip()
            if plain:
                return plain
        except Exception:
            pass
    return None


async def _invoke_provider_text_chat(
    provider: Any,
    prompt: str,
    system_prompt: str = "",
) -> Optional[str]:
    text_chat = getattr(provider, "text_chat", None)
    if not callable(text_chat):
        return None

    combined_prompt = f"{system_prompt}\n\n{prompt}" if system_prompt else prompt
    resp: Any = None
    try:
        if system_prompt:
            resp = await text_chat(prompt=prompt, system_prompt=system_prompt)
        else:
            resp = await text_chat(prompt=prompt)
    except TypeError:
        try:
            resp = await text_chat(prompt=combined_prompt)
        except TypeError:
            resp = await text_chat(combined_prompt)
    return _extract_llm_text(resp)


async def invoke_astrbot_llm(
    context: Any,
    prompt: str,
    *,
    system_prompt: str = "",
    umo: Optional[str] = None,
    log_debug: Optional[Callable[..., Any]] = None,
) -> Optional[str]:
    """调用宿主配置的聊天模型生成纯文本回复。

    优先级（面向 AstrBot >= 4.28.2）：
    1. `context.get_current_chat_provider_id(umo)` + `context.llm_generate(...)`（推荐公开接口）
    2. `context.get_using_provider_async(umo=umo)` + `provider.text_chat(...)`
    3. 轻量单元测试桩回退：`context.get_using_provider(...)` + `provider.text_chat(...)`
    """
    if context is None:
        return None

    effective_umo = resolve_session_umo(umo, context=context) if umo else None

    llm_generate = getattr(context, "llm_generate", None)
    get_prov_id = getattr(context, "get_current_chat_provider_id", None)
    if callable(llm_generate) and callable(get_prov_id):
        try:
            prov_id = await get_prov_id(effective_umo or "")
            if prov_id:
                resp = await llm_generate(
                    chat_provider_id=prov_id,
                    prompt=prompt,
                    system_prompt=system_prompt or None,
                )
                out = _extract_llm_text(resp)
                if out is not None:
                    return out
        except Exception as exc:
            if callable(log_debug):
                log_debug("context.llm_generate path skipped/failed: %s", exc)

    get_prov_async = getattr(context, "get_using_provider_async", None)
    if callable(get_prov_async):
        try:
            provider = await get_prov_async(umo=effective_umo)
            if provider is not None:
                return await _invoke_provider_text_chat(
                    provider, prompt, system_prompt=system_prompt
                )
        except Exception as exc:
            if callable(log_debug):
                log_debug("context.get_using_provider_async failed: %s", exc)

    get_prov_mock = getattr(context, "get_using_provider", None)
    if callable(get_prov_mock):
        try:
            provider = (
                get_prov_mock(umo=effective_umo)
                if effective_umo
                else get_prov_mock()
            )
        except TypeError:
            provider = get_prov_mock()
        if inspect.isawaitable(provider):
            provider = await provider
        if provider is not None:
            return await _invoke_provider_text_chat(
                provider, prompt, system_prompt=system_prompt
            )

    return None


# ---------------------------------------------------------------------------
# 4. 事件权限、多词指令参数与引用投稿组件归一化（纯 Python）
# ---------------------------------------------------------------------------
def extract_event_umo(event: Any) -> str:
    """提取事件所属会话的 `unified_msg_origin`。"""
    umo = getattr(event, "unified_msg_origin", None)
    if umo:
        return str(umo)
    session = getattr(event, "session", None)
    if session is not None:
        return str(session)
    return ""


def stop_event_propagation(event: Any) -> None:
    """标记指令事件已处理，防止 `ProcessStage` 继续穿透触发主聊天 Agent。"""
    stop_fn = getattr(event, "stop_event", None)
    if callable(stop_fn):
        try:
            stop_fn()
        except Exception:
            pass


def extract_sender_id(event: Any) -> str:
    """提取发送者用户 ID。"""
    if callable(getattr(event, "get_sender_id", None)):
        try:
            return str(event.get_sender_id() or "")
        except Exception:
            pass
    msg_obj = getattr(event, "message_obj", None)
    sender = getattr(msg_obj, "sender", None) if msg_obj is not None else None
    if isinstance(sender, Mapping):
        return str(sender.get("user_id", "") or "")
    if sender is not None:
        return str(getattr(sender, "user_id", "") or "")
    return ""


def is_bot_admin(event: Any, context: Any = None) -> bool:
    """判断消息发送者是否为 AstrBot 全局管理员。"""
    is_admin_attr = getattr(event, "is_admin", None)
    if callable(is_admin_attr):
        try:
            res = is_admin_attr()
        except Exception:
            res = None
        if inspect.iscoroutine(res):
            res.close()
            res = None
        if isinstance(res, bool) and res:
            return True
    elif isinstance(is_admin_attr, bool) and is_admin_attr:
        return True

    if str(getattr(event, "role", "") or "").strip().lower() in ("admin", "superadmin"):
        return True

    if context is not None and callable(getattr(context, "get_config", None)):
        try:
            sender_id = extract_sender_id(event)
            if sender_id:
                umo = extract_event_umo(event)
                try:
                    cfg = context.get_config(umo=umo) if umo else context.get_config()
                except TypeError:
                    cfg = context.get_config()
                admins = (cfg or {}).get("admins_id") if isinstance(cfg, Mapping) else None
                if admins and sender_id in {str(a).strip() for a in admins}:
                    return True
        except Exception:
            pass

    return False


def is_group_or_bot_admin(event: Any, context: Any = None) -> bool:
    """判断消息发送者是否为 AstrBot 全局管理员或当前群聊群主/管理员。"""
    if is_bot_admin(event, context=context):
        return True

    event_role = str(getattr(event, "role", "") or "").strip().lower()
    if event_role in ("owner", "admin"):
        return True

    msg_obj = getattr(event, "message_obj", None)
    if msg_obj is not None:
        sender = getattr(msg_obj, "sender", None)
        if sender is not None:
            sender_role = (
                sender.get("role", "")
                if isinstance(sender, Mapping)
                else getattr(sender, "role", "")
            )
            if str(sender_role or "").strip().lower() in ("owner", "admin"):
                return True

        raw = getattr(msg_obj, "raw_message", None)
        if isinstance(raw, Mapping):
            raw_sender = raw.get("sender")
            if isinstance(raw_sender, Mapping):
                raw_role = str(raw_sender.get("role", "") or "").strip().lower()
                if raw_role in ("owner", "admin"):
                    return True
        elif raw is not None:
            # QQ 官方频道机器人：raw_message.member.roles 包含 4(频道主) / 2(超管) / 5(子频道管理员)
            member = getattr(raw, "member", None)
            roles = getattr(member, "roles", None) if member is not None else None
            if isinstance(roles, (list, tuple, set, frozenset)):
                if any(str(r).strip() in _QQ_GUILD_ADMIN_ROLE_IDS for r in roles):
                    return True

    return False


def _strip_command_invocation(
    raw_text: str,
    command_names: Sequence[str],
    consumed_prefix: str = "",
) -> Optional[str]:
    text = (raw_text or "").strip()
    if not text:
        return None
    text = _LEADING_AT_RE.sub("", text).strip()

    prefixes: list[str] = []
    if consumed_prefix:
        prefixes.append(consumed_prefix)
    prefixes.extend(_COMMON_WAKE_PREFIXES)
    for p in prefixes:
        if p and text.startswith(p):
            text = text[len(p) :].lstrip()
            break

    sorted_cmds = sorted(
        (c.strip() for c in command_names if c and c.strip()), key=len, reverse=True
    )
    for cmd in sorted_cmds:
        if text == cmd:
            return ""
        if text.startswith(cmd) and (len(text) == len(cmd) or text[len(cmd)].isspace()):
            return text[len(cmd) :].strip()
    return None


def extract_command_tail(
    event: Any,
    command_names: Sequence[str],
    fallback_arg: str = "",
) -> str:
    """提取指令名之后的完整多词参数串（避免 `CommandFilter` 默认按空白截断仅剩首词）。"""
    consumed = ""
    if callable(getattr(event, "get_extra", None)):
        try:
            consumed = str(event.get_extra("_consumed_wake_prefix", "") or "")
        except TypeError:
            try:
                extras = event.get_extra()
                if isinstance(extras, Mapping):
                    consumed = str(extras.get("_consumed_wake_prefix", "") or "")
            except Exception:
                pass
        except Exception:
            pass

    raw_candidates: list[str] = []
    if callable(getattr(event, "get_message_str", None)):
        try:
            s = event.get_message_str()
            if isinstance(s, str) and s.strip():
                raw_candidates.append(s)
        except Exception:
            pass
    msg_str_attr = getattr(event, "message_str", None)
    if isinstance(msg_str_attr, str) and msg_str_attr.strip():
        raw_candidates.append(msg_str_attr)

    for candidate in raw_candidates:
        tail = _strip_command_invocation(
            candidate, command_names, consumed_prefix=consumed
        )
        if tail is not None:
            if tail:
                return tail
            return (fallback_arg or "").strip()

    return (fallback_arg or "").strip()


def extract_quoted_msg_id(event: Any) -> str:
    """从事件原始段或 `Reply` 组件提取被引用消息的 ID。"""
    msg_obj = getattr(event, "message_obj", None)
    if msg_obj is not None:
        raw = getattr(msg_obj, "raw_message", None)
        if isinstance(raw, Mapping):
            for seg in raw.get("message") or []:
                if isinstance(seg, Mapping) and seg.get("type") == "reply":
                    data = seg.get("data")
                    mid = data.get("id") if isinstance(data, Mapping) else None
                    if mid:
                        return str(mid)
        for comp in getattr(msg_obj, "message", None) or []:
            if type(comp).__name__.lower() == "reply":
                mid = getattr(comp, "id", None) or getattr(comp, "message_id", None)
                if mid:
                    return str(mid)
    return ""


def extract_onebot_notice(event: Any) -> Optional[dict[str, Any]]:
    """若事件承载 OneBot `post_type == 'notice'` 载荷则返回其字典副本，否则返回 None。"""
    msg_obj = getattr(event, "message_obj", None)
    raw = getattr(msg_obj, "raw_message", None) if msg_obj is not None else None
    if isinstance(raw, Mapping) and raw.get("post_type") == "notice":
        return dict(raw)
    return None


def _normalize_component_to_chat_parts(
    comp: Any,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    parts: list[dict[str, Any]] = []
    nested: list[dict[str, Any]] = []

    if isinstance(comp, Mapping):
        ctype = str(comp.get("type", "text")).lower()
        data = comp.get("data") if isinstance(comp.get("data"), Mapping) else comp
        if ctype in ("text", "plain"):
            txt = str(data.get("text", "") or "").strip()
            if txt:
                parts.append({"type": "text", "text": txt})
        elif ctype in ("image", "gif"):
            url = str(data.get("url") or data.get("file") or "").strip()
            entry: dict[str, Any] = {"type": "gif" if ctype == "gif" else "image"}
            if url:
                entry["url"] = url
            if comp.get("data_bytes") is not None:
                entry["data_bytes"] = comp["data_bytes"]
            if comp.get("filename"):
                entry["filename"] = comp["filename"]
            if comp.get("mime"):
                entry["mime"] = comp["mime"]
            if comp.get("media_id"):
                entry["media_id"] = comp["media_id"]
            if len(entry) > 1:
                parts.append(entry)
        elif ctype in ("video", "short_video", "video_file"):
            parts.append(
                {
                    "type": "video",
                    "file": str(data.get("file") or data.get("url") or ""),
                }
            )
        elif ctype in ("node", "forward", "forward_quote"):
            sub_nodes = (
                data.get("content") or data.get("messages") or data.get("nodes") or []
            )
            if isinstance(sub_nodes, list):
                if ctype == "node":
                    norm = normalize_chat_node(comp)
                    if norm is not None:
                        nested.append(norm)
                else:
                    for sn in sub_nodes:
                        norm = normalize_chat_node(sn)
                        if norm is not None:
                            nested.append(norm)
        return parts, nested

    cname = type(comp).__name__.lower()
    if cname == "plain":
        txt = str(getattr(comp, "text", "") or "").strip()
        if txt:
            parts.append({"type": "text", "text": txt})
    elif cname == "image":
        url = str(
            getattr(comp, "url", "")
            or getattr(comp, "path", "")
            or getattr(comp, "file", "")
            or ""
        ).strip()
        if url:
            parts.append({"type": "image", "url": url})
    elif cname == "video":
        parts.append(
            {
                "type": "video",
                "file": str(getattr(comp, "file", "") or getattr(comp, "url", "") or ""),
            }
        )
    elif cname == "node":
        norm = normalize_chat_node(comp)
        if norm is not None:
            nested.append(norm)
    elif cname in ("nodes", "forward"):
        for sn in getattr(comp, "nodes", None) or getattr(comp, "content", None) or []:
            norm = normalize_chat_node(sn)
            if norm is not None:
                nested.append(norm)
    return parts, nested


def normalize_chat_node(node: Any) -> Optional[dict[str, Any]]:
    """将插件节点字典、OneBot `get_forward_msg` 节点或 AstrBot `Node` 组件归一化。"""
    if isinstance(node, Mapping):
        if node.get("type") == "node" and isinstance(node.get("data"), Mapping):
            inner = node["data"]
            sender_id = (
                inner.get("user_id")
                or inner.get("uin")
                or inner.get("sender_id")
                or (inner.get("sender") or {}).get("user_id")
                if isinstance(inner.get("sender"), Mapping)
                else inner.get("user_id") or inner.get("uin")
            )
            nickname = (
                inner.get("nickname")
                or inner.get("name")
                or (
                    inner["sender"].get("nickname")
                    if isinstance(inner.get("sender"), Mapping)
                    else ""
                )
            )
            raw_content = inner.get("content") or inner.get("message") or []
            if isinstance(raw_content, str):
                raw_content = [{"type": "text", "text": raw_content}]
            parts: list[dict[str, Any]] = []
            nested: list[dict[str, Any]] = []
            if isinstance(raw_content, list):
                for seg in raw_content:
                    p, n = _normalize_component_to_chat_parts(seg)
                    parts.extend(p)
                    nested.extend(n)
            out: dict[str, Any] = {
                "user_id": str(sender_id or nickname or "unknown"),
                "nickname": str(nickname or ""),
                "time_label": str(inner.get("time_label") or ""),
                "content": parts,
            }
            if nested:
                out["nested_nodes"] = nested
            return out

        if "content" in node:
            return dict(node)
        if "message" in node:
            sender = (
                node.get("sender") if isinstance(node.get("sender"), Mapping) else {}
            )
            raw_msg = node.get("message") or []
            if isinstance(raw_msg, str):
                raw_msg = [{"type": "text", "text": raw_msg}]
            parts = []
            nested = []
            if isinstance(raw_msg, list):
                for seg in raw_msg:
                    p, n = _normalize_component_to_chat_parts(seg)
                    parts.extend(p)
                    nested.extend(n)
            out = {
                "user_id": str(
                    sender.get("user_id")
                    or node.get("user_id")
                    or sender.get("nickname")
                    or "unknown"
                ),
                "nickname": str(sender.get("nickname") or ""),
                "content": parts,
            }
            if nested:
                out["nested_nodes"] = nested
            return out
        return dict(node)

    cname = type(node).__name__.lower()
    if cname == "node":
        raw_content = getattr(node, "content", None) or []
        parts = []
        nested = []
        for comp in raw_content:
            p, n = _normalize_component_to_chat_parts(comp)
            parts.extend(p)
            nested.extend(n)
        uin = str(getattr(node, "uin", "") or "").strip()
        name = str(getattr(node, "name", "") or "").strip()
        out = {
            "user_id": uin if uin and uin != "0" else (name or "unknown"),
            "nickname": name,
            "content": parts,
        }
        if nested:
            out["nested_nodes"] = nested
        return out
    return None


def _collect_components_into(
    components: Sequence[Any],
    *,
    text_parts: list[str],
    images: list[dict[str, Any]],
    videos: list[dict[str, Any]],
    chat_nodes: list[dict[str, Any]],
    forward_ids: list[str],
    strip_command_names: Sequence[str] = (),
    is_reply_chain: bool = False,
) -> None:
    has_reply = not is_reply_chain and any(
        type(c).__name__.lower() == "reply" for c in components
    )
    first_plain = True
    for comp in components:
        cname = type(comp).__name__.lower()
        if cname == "reply" and not is_reply_chain:
            reply_chain = getattr(comp, "chain", None) or []
            if reply_chain:
                _collect_components_into(
                    reply_chain,
                    text_parts=text_parts,
                    images=images,
                    videos=videos,
                    chat_nodes=chat_nodes,
                    forward_ids=forward_ids,
                    strip_command_names=(),
                    is_reply_chain=True,
                )
            else:
                reply_str = str(getattr(comp, "message_str", "") or "").strip()
                if reply_str:
                    text_parts.append(reply_str)
        elif cname == "plain":
            txt = str(getattr(comp, "text", "") or "").strip()
            if not txt:
                continue
            if first_plain and not is_reply_chain and strip_command_names:
                first_plain = False
                stripped = _strip_command_invocation(txt, strip_command_names)
                if stripped is not None:
                    if has_reply:
                        continue
                    non_tag_tokens = [
                        tok for tok in stripped.split() if not tok.startswith("#")
                    ]
                    cleaned_tail = " ".join(non_tag_tokens).strip()
                    if cleaned_tail:
                        text_parts.append(cleaned_tail)
                    continue
            first_plain = False
            text_parts.append(txt)
        elif cname == "image":
            url = str(
                getattr(comp, "url", "")
                or getattr(comp, "path", "")
                or getattr(comp, "file", "")
                or ""
            ).strip()
            if url:
                images.append({"url": url})
        elif cname == "video":
            # OneBot 的 file 常是平台资源 ID；优先使用实际下载地址或宿主临时路径。
            location = (
                getattr(comp, "url", None)
                or getattr(comp, "path", None)
                or getattr(comp, "file", None)
            )
            videos.append({"file": str(location or "").strip()})
        elif cname == "node":
            norm = normalize_chat_node(comp)
            if norm is not None:
                chat_nodes.append(norm)
        elif cname == "nodes":
            raw_nodes = (
                getattr(comp, "nodes", None) or getattr(comp, "content", None) or []
            )
            if isinstance(raw_nodes, list):
                for n in raw_nodes:
                    norm = normalize_chat_node(n)
                    if norm is not None:
                        chat_nodes.append(norm)
        elif cname == "forward":
            raw_nodes = (
                getattr(comp, "nodes", None) or getattr(comp, "content", None) or []
            )
            if isinstance(raw_nodes, list) and raw_nodes:
                for n in raw_nodes:
                    norm = normalize_chat_node(n)
                    if norm is not None:
                        chat_nodes.append(norm)
            else:
                fid = str(getattr(comp, "id", "") or "").strip()
                if fid:
                    forward_ids.append(fid)


def extract_submission_parts(
    event: Any,
    *,
    command_names: Sequence[str] = ("投稿",),
) -> dict[str, Any]:
    """从消息事件（含引用 `Reply.chain`、`Node`/`Nodes`）同步提取投稿要素。"""
    images: list[dict[str, Any]] = []
    videos: list[dict[str, Any]] = []
    chat_nodes: list[dict[str, Any]] = []
    text_parts: list[str] = []
    forward_ids: list[str] = []

    msg_obj = getattr(event, "message_obj", None)
    components = getattr(msg_obj, "message", None) or []
    _collect_components_into(
        components,
        text_parts=text_parts,
        images=images,
        videos=videos,
        chat_nodes=chat_nodes,
        forward_ids=forward_ids,
        strip_command_names=command_names,
    )
    return {
        "text": "\n".join(text_parts).strip(),
        "images": images,
        "videos": videos,
        "chat_nodes": chat_nodes,
        "forward_ids": forward_ids,
    }


async def extract_submission_parts_async(
    event: Any,
    *,
    context: Any = None,
    command_names: Sequence[str] = ("投稿",),
    log_debug: Optional[Callable[..., Any]] = None,
) -> dict[str, Any]:
    """异步提取投稿要素，并在引用合并转发 `Forward(id=...)` 时通过 `get_forward_msg` 展开节点。"""
    parts = extract_submission_parts(event, command_names=command_names)
    forward_ids: list[str] = parts.get("forward_ids") or []
    if forward_ids and not parts["chat_nodes"]:
        umo = extract_event_umo(event)
        client = resolve_onebot_client(context=context, group_umo=umo, event=event)
        if client is not None:
            for fid in forward_ids[:2]:
                try:
                    try:
                        fwd_resp = await call_onebot_action(
                            client, "get_forward_msg", id=fid
                        )
                    except Exception:
                        fwd_resp = await call_onebot_action(
                            client, "get_forward_msg", message_id=fid
                        )
                    raw_msgs = (
                        fwd_resp.get("messages") or fwd_resp.get("message") or []
                        if isinstance(fwd_resp, Mapping)
                        else []
                    )
                    if isinstance(raw_msgs, list):
                        for raw_node in raw_msgs:
                            norm = normalize_chat_node(raw_node)
                            if norm is not None:
                                parts["chat_nodes"].append(norm)
                except Exception as exc:
                    if callable(log_debug):
                        log_debug("get_forward_msg(%s) failed during /投稿: %s", fid, exc)
    return parts
