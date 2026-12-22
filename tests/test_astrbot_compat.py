"""受支持的 AstrBot >= 4.28.2 宿主兼容层约定与架构边界测试。"""

from __future__ import annotations

import ast
import asyncio
from dataclasses import dataclass, field
import io
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

from aiohttp import web
from PIL import Image as PILImage
import pytest
import yaml

import astrbot_compat
from astrbot_compat import (
    ASTRBOT_AVAILABLE,
    ASTRBOT_VERSION,
    Forward,
    MIN_ASTRBOT_VERSION,
    Node,
    Nodes,
    PLUGIN_NAME,
    PLUGIN_REPO,
    PLUGIN_VERSION,
    Plain,
    Reply,
    detect_platform_type,
    extract_image_local_path,
    extract_submission_parts_async,
    parse_version_tuple,
    pre_migrate_disk_config_if_needed,
    resolve_platform_adapter,
    resolve_platform_name,
    resolve_session_umo,
)
import main as plugin_main
from main import SowingDiscordPlugin
from models.meme import (
    ChatContentPart,
    ChatMessageNode,
    MemeBlock,
    MemeItem,
    RenderedImage,
)
from pipeline.commentary import CommentaryGenerator
from sinks import astrbot_sink
from sinks.astrbot_sink import AstrBotSink
from sinks.media_cache import MediaCache
from utils import host_compat

RECOMMENDED_PLUGIN_CATEGORIES = frozenset(
    {
        "utility",
        "ai_context",
        "entertainment",
        "game",
        "media",
        "productivity",
        "integration",
        "platform_adapter",
        "provider_adapter",
        "other",
    }
)
FORBIDDEN_HOST_INTERNAL_ATTRS = frozenset(
    {
        "provider_manager",
        "platform_manager",
        "persona_manager",
        "conversation_manager",
        "_star_manager",
        "provider_config",
    }
)
EXCLUDED_TOP_LEVEL_DIRS = frozenset(
    {
        ".git",
        ".github",
        ".pytest_cache",
        ".venv",
        "__pycache__",
        ".data",
        "data",
        "tests",
    }
)
COMPAT_MODULES = frozenset({"astrbot_compat.py", "utils/host_compat.py"})


def _iter_production_python_files(root: Path):
    for path in sorted(root.rglob("*.py")):
        rel = path.relative_to(root)
        if rel.parts[0] in EXCLUDED_TOP_LEVEL_DIRS or "__pycache__" in rel.parts:
            continue
        if rel.as_posix() in COMPAT_MODULES:
            continue
        yield path


def test_internal_imports_and_host_managers_stay_in_compat_modules() -> None:
    """确保除 compat 模块外，业务模块绝不导入 `astrbot.core` 或直接触碰宿主私有管理器。"""
    root = Path(__file__).resolve().parents[1]
    for path in _iter_production_python_files(root):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                module = node.module or ""
                assert not module.startswith("astrbot.core"), f"{path}:{node.lineno}"
                assert not (
                    module == "astrbot"
                    and any(alias.name == "core" for alias in node.names)
                ), f"{path}:{node.lineno}"
            elif isinstance(node, ast.Import):
                assert not any(
                    alias.name.startswith("astrbot.core") for alias in node.names
                ), f"{path}:{node.lineno}"
            elif isinstance(node, ast.Attribute):
                assert node.attr not in FORBIDDEN_HOST_INTERNAL_ATTRS, (
                    f"{path}:{node.lineno}: 直接访问 .{node.attr} 应收口到 compat 模块"
                )
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id in {"getattr", "hasattr", "setattr", "delattr"}
                and len(node.args) >= 2
                and isinstance(node.args[1], ast.Constant)
                and node.args[1].value in FORBIDDEN_HOST_INTERNAL_ATTRS
            ):
                pytest.fail(
                    f"{path}:{node.lineno}: 反射访问 {node.args[1].value!r} 应收口到 compat 模块"
                )


def test_host_compat_has_no_astrbot_imports() -> None:
    """确保 `utils/host_compat.py` 保持零 `astrbot` 导入。"""
    root = Path(__file__).resolve().parents[1]
    tree = ast.parse((root / "utils" / "host_compat.py").read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            assert not (node.module or "").startswith("astrbot")
        elif isinstance(node, ast.Import):
            assert not any(alias.name.startswith("astrbot") for alias in node.names)


def test_no_stdlib_logging_and_logger_strictly_from_astrbot_api() -> None:
    """确保全库严禁使用内置 `logging` 模块或 `getLogger`，且业务模块 `logger` 仅从 `astrbot.api` 导入。"""
    root = Path(__file__).resolve().parents[1]
    for path in sorted(root.rglob("*.py")):
        rel = path.relative_to(root)
        if rel.parts[0] in {".git", ".github", ".pytest_cache", ".venv", "__pycache__", ".data", "data"}:
            continue
        is_test_file = rel.parts[0] == "tests"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name != "logging" and not alias.name.startswith(
                        "logging."
                    ), f"{path}:{node.lineno}: 严禁导入内置 logging 模块"
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                assert module != "logging" and not module.startswith(
                    "logging."
                ), f"{path}:{node.lineno}: 严禁从内置 logging 模块导入"
                if not is_test_file and any(
                    (alias.asname or alias.name) == "logger" for alias in node.names
                ):
                    assert (
                        module == "astrbot.api" and node.level == 0
                    ), f"{path}:{node.lineno}: logger 必须严格通过 `from astrbot.api import logger` 导入"
            elif isinstance(node, ast.Attribute):
                assert (
                    node.attr != "getLogger"
                ), f"{path}:{node.lineno}: 严禁调用 getLogger()"


def test_metadata_yaml_declares_v430_marketplace_category() -> None:
    """确保 `metadata.yaml` 完整声明 `>=4.28.2` 版本约束与 v4.30 插件市场字段。"""
    root = Path(__file__).resolve().parents[1]
    metadata = yaml.safe_load((root / "metadata.yaml").read_text(encoding="utf-8"))
    assert metadata["name"] == PLUGIN_NAME == "astrbot_sowing_discord"
    assert metadata["version"] == PLUGIN_VERSION == "2.0.5"
    assert metadata["repo"] == PLUGIN_REPO
    assert metadata["category"] == "entertainment"
    assert metadata["category"] in RECOMMENDED_PLUGIN_CATEGORIES
    assert metadata["display_name"]
    assert metadata["short_desc"]
    assert metadata["astrbot_version"] == MIN_ASTRBOT_VERSION == ">=4.28.2"
    assert metadata["social_link"]
    assert isinstance(metadata["tags"], list) and metadata["tags"]
    assert isinstance(metadata["support_platforms"], list)
    for expected_plat in (
        "aiocqhttp",
        "qq_official",
        "qq_official_webhook",
        "telegram",
        "discord",
        "weixin_oc",
    ):
        assert expected_plat in metadata["support_platforms"]

    logo_file = root / "logo.png"
    assert logo_file.is_file()
    assert logo_file.stat().st_size < 1_000_000
    with PILImage.open(logo_file) as logo_img:
        assert logo_img.format == "PNG"
        assert logo_img.width == logo_img.height >= 256


@pytest.mark.skipif(
    not ASTRBOT_AVAILABLE,
    reason="宿主运行时类型同一性断言仅在安装 AstrBot 的环境中执行",
)
def test_public_exports_preserve_runtime_type_identity() -> None:
    from astrbot.api.event import MessageChain as HostMessageChain
    from astrbot.api.message_components import (
        Image as HostImage,
        Plain as HostPlain,
        Reply as HostReply,
    )
    from astrbot.api.platform import MessageType as HostMessageType
    from astrbot.api.star import Star as HostStar

    assert parse_version_tuple(ASTRBOT_VERSION) >= (4, 28, 2)
    assert astrbot_sink.Plain is HostPlain
    assert astrbot_sink.Image is HostImage
    assert astrbot_sink.MessageChain is HostMessageChain
    assert astrbot_compat.Reply is HostReply
    assert astrbot_compat.MessageType is HostMessageType
    assert plugin_main.Star is HostStar
    assert issubclass(SowingDiscordPlugin, HostStar)

    session = astrbot_compat.MessageSession.from_str("qq_napcat:GroupMessage:12345")
    assert str(session) == "qq_napcat:GroupMessage:12345"
    assert session.message_type is HostMessageType.GROUP_MESSAGE
    assert astrbot_compat.get_star_handlers_registry() is not None


@pytest.mark.asyncio
async def test_provider_platform_and_reload_compat_helpers() -> None:
    async def reload_tuple(name: str):
        return name == "astrbot_sowing_discord", None

    async def reload_bool(name: str):
        return name == "astrbot_sowing_discord"

    public_platform = SimpleNamespace(
        meta=lambda: SimpleNamespace(id="public1", name="telegram")
    )
    context = SimpleNamespace(
        provider_manager=SimpleNamespace(inst_map={"vision": object()}),
        get_platform_inst=lambda pid: public_platform if pid == "public1" else None,
        platform_manager=SimpleNamespace(
            get_insts=lambda: [
                SimpleNamespace(
                    meta=lambda: SimpleNamespace(id="qq1", name="aiocqhttp")
                ),
                SimpleNamespace(
                    meta=lambda: (_ for _ in ()).throw(RuntimeError("bad"))
                ),
            ]
        ),
        _star_manager=SimpleNamespace(reload=reload_tuple),
    )
    assert host_compat.is_provider_registered(context, "vision") is True
    assert host_compat.is_provider_registered(context, "missing") is False
    assert host_compat.is_provider_registered(context, "") is False
    assert host_compat.is_provider_registered(SimpleNamespace(), "vision") is None
    assert host_compat.is_provider_registered(None, "vision") is None

    assert resolve_platform_name(context, "public1") == "telegram"
    assert resolve_platform_name(context, "qq1") == "aiocqhttp"
    assert resolve_platform_name(context, "qq1:GroupMessage:888") == "aiocqhttp"
    assert resolve_platform_name(context, "unknown") == ""
    assert resolve_platform_name(None, "qq1") == ""
    assert detect_platform_type("gewechat:GroupMessage:room1", None) == "gewechat"
    assert detect_platform_type("123456789", None) == "aiocqhttp"

    assert astrbot_compat.can_reload_plugin(context) is True
    assert (
        await astrbot_compat.reload_plugin(context, "astrbot_sowing_discord") is True
    )
    assert await astrbot_compat.reload_plugin(context, "other") is False

    bool_reload_ctx = SimpleNamespace(_star_manager=SimpleNamespace(reload=reload_bool))
    assert (
        await astrbot_compat.reload_plugin(bool_reload_ctx, "astrbot_sowing_discord")
        is True
    )

    provider_v4 = SimpleNamespace(
        modalities=[],
        provider_config={"modalities": ["Tool_Use", "Image"], "model": "cfg-model"},
        meta=lambda: SimpleNamespace(id="v4-id", model="meta-model"),
    )
    provider_sdk = SimpleNamespace(
        id="sdk-id",
        modalities={"tool_use"},
        model="sdk-model",
    )
    assert astrbot_compat.provider_supports_modalities(
        provider_v4, ("tool_use", "image")
    )
    assert not astrbot_compat.provider_supports_modalities(provider_sdk, ("image",))
    assert astrbot_compat.get_provider_id(provider_v4) == "v4-id"
    assert astrbot_compat.get_provider_id(provider_sdk) == "sdk-id"
    assert astrbot_compat.get_provider_model_name(provider_v4) == "meta-model"
    assert astrbot_compat.get_provider_model_name(provider_sdk) == "sdk-model"


@pytest.mark.asyncio
async def test_pre_migrate_disk_config_preserves_v1_keys_before_schema_strip(
    tmp_path: Path,
) -> None:
    cfg_file = tmp_path / "astrbot_sowing_discord_config.json"
    data_dir = tmp_path / "plugin_data"
    v1_raw = {
        "banshi_target_list": ["777001", "aiocqhttp:GroupMessage:777002"],
        "banshi_group_list": ["666001"],
        "banshi_cooldown_minutes": 30,
        "banshi_emoji_threshold": 5,
        "banshi_quiet_hours": "02:00-07:30",
    }
    cfg_file.write_text(json.dumps(v1_raw, ensure_ascii=False), encoding="utf-8-sig")

    pre_report = pre_migrate_disk_config_if_needed(
        plugin_name="astrbot_sowing_discord",
        config_file=cfg_file,
        data_dir=data_dir,
    )
    assert pre_report is not None and pre_report.migrated is True
    assert (data_dir / "config.v1.bak.json").is_file()

    disk_after = json.loads(cfg_file.read_text(encoding="utf-8-sig"))
    assert disk_after["target_groups"] == ["777001", "aiocqhttp:GroupMessage:777002"]
    assert disk_after["local_onebot_groups"] == ["666001"]
    assert disk_after["cooldown_sec"] == 1800
    assert disk_after["local_emoji_threshold"] == 5
    assert disk_after["quiet_hours"] == "02:00-07:30"
    assert not any(k.startswith("banshi_") for k in disk_after)

    class _CfgWithPath(dict):
        config_path = str(cfg_file)

    plugin = SowingDiscordPlugin(
        context=None,
        config=_CfgWithPath(disk_after),
        data_dir=data_dir,
        start_background_tasks=False,
    )
    try:
        assert plugin.migration_report.migrated is True
        assert "迁移提示" in plugin.admin_handler.handle(
            "aiocqhttp:GroupMessage:777002", "状态"
        )
    finally:
        await plugin.terminate()


@pytest.mark.asyncio
async def test_llm_commentary_across_astrbot_v428_to_v430_sdk() -> None:
    item = MemeItem(
        id="llm-mat",
        title="逆天群友",
        summary="把路由器放进微波炉屏蔽信号",
        tags=["沙雕", "数码"],
        blocks=[MemeBlock(type="text", text="x")],
    )

    # 1. AstrBot >= 4.28.2 推荐公开链路 (`get_current_chat_provider_id` + `llm_generate`)
    t1_calls: list[dict[str, Any]] = []

    @dataclass
    class _RespV430:
        completion_text: str

    class _CtxV430:
        async def get_current_chat_provider_id(self, umo: str) -> str:
            t1_calls.append({"umo": umo})
            return "openai/gpt-4o-mini"

        async def llm_generate(
            self,
            *,
            chat_provider_id: str,
            prompt: str,
            system_prompt: Optional[str] = None,
            **_kw: Any,
        ) -> _RespV430:
            t1_calls.append(
                {"provider_id": chat_provider_id, "has_sys": bool(system_prompt)}
            )
            return _RespV430(completion_text="微波炉表示这锅我不背")

    out_v430 = await CommentaryGenerator(context=_CtxV430()).generate(
        item, force=True, umo="qq_napcat:GroupMessage:1001"
    )
    assert out_v430 == "微波炉表示这锅我不背"
    assert t1_calls[0]["umo"] == "qq_napcat:GroupMessage:1001"
    assert t1_calls[1]["provider_id"] == "openai/gpt-4o-mini"

    # 2. AstrBot >= 4.28.2 异步提供方回退链路 (`get_using_provider_async(umo=...)`)
    class _ProvV428:
        async def text_chat(
            self, *, prompt: str, system_prompt: str = ""
        ) -> _RespV430:
            assert prompt and system_prompt
            return _RespV430(completion_text="物理屏蔽大师")

    class _CtxV428:
        def get_using_provider(self, umo: Optional[str] = None) -> Any:
            raise AssertionError(
                "存在 get_using_provider_async 时不应调用已废弃的同步 get_using_provider"
            )

        async def get_using_provider_async(
            self, umo: Optional[str] = None
        ) -> _ProvV428:
            assert umo == "qq_napcat:GroupMessage:1002"
            return _ProvV428()

    out_v428 = await CommentaryGenerator(context=_CtxV428()).generate(
        item, force=True, umo="qq_napcat:GroupMessage:1002"
    )
    assert out_v428 == "物理屏蔽大师"


@pytest.mark.asyncio
async def test_v4_custom_platform_id_multi_instance_and_bare_group_routing(
    tmp_path: Path,
) -> None:
    @dataclass
    class _Meta:
        id: str
        name: str

    class _FakeCQHttp:
        def __init__(self, tag: str):
            self.tag = tag
            self.calls: list[tuple[str, dict[str, Any]]] = []

        async def call_action(self, action: str, **params: Any) -> dict[str, Any]:
            self.calls.append((action, params))
            return {"message_id": f"{self.tag}-{len(self.calls)}"}

    class _FakePlatform:
        def __init__(self, pid: str, name: str, bot: Any = None):
            self._meta = _Meta(id=pid, name=name)
            self.bot = bot

        def meta(self) -> _Meta:
            return self._meta

        def get_client(self) -> Any:
            return self.bot

    bot_a = _FakeCQHttp("botA")
    bot_b = _FakeCQHttp("botB")
    plat_qq_a = _FakePlatform("napcat_a", "aiocqhttp", bot_a)
    plat_qq_b = _FakePlatform("napcat_b", "aiocqhttp", bot_b)
    plat_wx = _FakePlatform("wx_work_1", "gewechat", None)

    class _FakePM:
        platform_insts = [plat_qq_a, plat_qq_b, plat_wx]

    class _CtxV4Multi:
        platform_manager = _FakePM()
        sent: list[tuple[str, Any]] = []

        def get_platform_inst(self, platform_id: str) -> Any:
            for p in self.platform_manager.platform_insts:
                if p.meta().id == platform_id:
                    return p
            return None

        def get_platform(self, _name: str) -> Any:
            raise AssertionError("禁止调用已废弃的 get_platform()")

        async def send_message(self, session: str, chain: Any) -> bool:
            prefix = session.split(":", 1)[0]
            if self.get_platform_inst(prefix) is None:
                return False
            self.sent.append((session, chain))
            return True

    ctx = _CtxV4Multi()

    assert detect_platform_type("napcat_b:GroupMessage:888", context=ctx) == "aiocqhttp"
    assert detect_platform_type("wx_work_1:GroupMessage:room9", context=ctx) == "gewechat"
    assert resolve_session_umo("999111", context=ctx) == "napcat_a:GroupMessage:999111"
    assert (
        resolve_session_umo("aiocqhttp:GroupMessage:999111", context=ctx)
        == "napcat_a:GroupMessage:999111"
    )
    assert (
        resolve_session_umo("napcat_b:GroupMessage:999222", context=ctx)
        == "napcat_b:GroupMessage:999222"
    )
    assert (
        resolve_platform_adapter(ctx, "napcat_b:GroupMessage:999222", "aiocqhttp")
        is plat_qq_b
    )

    app = web.Application()
    buf = io.BytesIO()
    PILImage.new("RGB", (8, 8), color=(100, 150, 200)).save(buf, format="WEBP")
    webp_bytes = buf.getvalue()

    async def h_img(_r: web.Request) -> web.Response:
        return web.Response(body=webp_bytes, content_type="image/webp")

    app.router.add_get("/img.webp", h_img)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
    origin = f"http://127.0.0.1:{port}"

    cache = MediaCache(tmp_path / "wx_cache", trusted_origins=[origin])
    sink = AstrBotSink(
        context=ctx,
        media_cache=cache,
        qq_native_forward=True,
        trusted_origins=[origin],
    )
    try:
        chat_meme = MemeItem(
            id="m-fwd",
            blocks=[
                MemeBlock(
                    type="chat_record",
                    rendered_images=[RenderedImage(url=f"{origin}/img.webp")],
                    messages=[
                        ChatMessageNode(
                            sender_alias="群友A",
                            content=[ChatContentPart(type="text", text="多实例精准路由")],
                        )
                    ],
                )
            ],
        )
        res_qq_b = await sink.deliver(chat_meme, "napcat_b:GroupMessage:555666")
        assert res_qq_b.ok is True
        assert res_qq_b.used_native_forward is True
        assert res_qq_b.bot_msg_id == "botB-1"
        assert len(bot_a.calls) == 0
        assert bot_b.calls[0][0] == "send_group_forward_msg"
        assert bot_b.calls[0][1]["group_id"] == 555666

        res_wx = await sink.deliver(chat_meme, "wx_work_1:GroupMessage:room9")
        assert res_wx.ok is True
        assert res_wx.used_native_forward is False
        sent_session, sent_chain = ctx.sent[-1]
        assert sent_session == "wx_work_1:GroupMessage:room9"
        local_jpg = extract_image_local_path(sent_chain.chain[0])
        assert (
            local_jpg is not None
            and local_jpg.exists()
            and local_jpg.suffix == ".jpg"
        )

        res_bad = await sink.deliver(
            MemeItem(id="m-bad", blocks=[MemeBlock(type="text", text="hello")]),
            "nonexistent_adapter:GroupMessage:123",
        )
        assert res_bad.ok is False
        assert "No active AstrBot platform" in (res_bad.error or "")
    finally:
        await cache.close()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_multiword_commands_quoted_submit_forward_and_notice_routing(
    tmp_path: Path,
) -> None:
    submissions: list[dict[str, Any]] = []
    uploads: list[bytes] = []
    app = web.Application()

    async def h_meta(_r: web.Request) -> web.Response:
        return web.json_response({"hub_id": "official-main", "schema_version": "1.0"})

    async def h_chal(_r: web.Request) -> web.Response:
        return web.json_response(
            {"challenge_id": "c", "nonce_prefix": "p", "difficulty_bits": 4}
        )

    async def h_reg(_r: web.Request) -> web.Response:
        return web.json_response({"instance_id": "i1", "instance_token": "t1"})

    async def h_upload(req: web.Request) -> web.Response:
        reader = await req.multipart()
        fld = await reader.next()
        assert fld is not None
        uploads.append(await fld.read())
        return web.json_response(
            {"media_id": f"m-{len(uploads)}", "duplicate": False}
        )

    async def h_sub(req: web.Request) -> web.Response:
        body = await req.json()
        submissions.append(body)
        return web.json_response(
            {"submission_id": f"sub-{len(submissions)}", "status": "pending"}
        )

    async def h_img(_r: web.Request) -> web.Response:
        return web.Response(body=b"\x89PNG\r\n\x1a\nQUOTED", content_type="image/png")

    app.router.add_get("/api/v1/meta", h_meta)
    app.router.add_get("/api/v1/instances/challenge", h_chal)
    app.router.add_post("/api/v1/instances/register", h_reg)
    app.router.add_post("/api/v1/submissions/media", h_upload)
    app.router.add_post("/api/v1/submissions", h_sub)
    app.router.add_get("/quoted.png", h_img)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
    origin = f"http://127.0.0.1:{port}"

    class _FakeBot:
        async def call_action(self, action: str, **params: Any) -> dict[str, Any]:
            if action == "get_forward_msg":
                assert params.get("id") == "fwd-777"
                return {
                    "messages": [
                        {
                            "type": "node",
                            "data": {
                                "user_id": "10001",
                                "nickname": "张三",
                                "content": [
                                    {"type": "text", "data": {"text": "第一句逆天发言"}}
                                ],
                            },
                        },
                        {
                            "type": "node",
                            "data": {
                                "user_id": "10002",
                                "nickname": "李四",
                                "content": [
                                    {"type": "text", "data": {"text": "第二句神回复"}}
                                ],
                            },
                        },
                    ]
                }
            if action == "get_msg":
                return {
                    "message_id": params["message_id"],
                    "message": [{"type": "text", "data": {"text": "本地群热梗被采集"}}],
                }
            return {}

    @dataclass
    class _MsgObj:
        message: list[Any] = field(default_factory=list)
        raw_message: Any = field(default_factory=dict)
        sender: Any = field(default_factory=lambda: {"user_id": "u1", "role": "admin"})

    class _AstrEventSim:
        def __init__(
            self,
            message_str: str,
            components: list[Any],
            *,
            raw_message: Optional[dict[str, Any]] = None,
            umo: str = "aiocqhttp:GroupMessage:30001",
        ):
            self.unified_msg_origin = umo
            self.message_str = message_str
            self.role = "admin"
            self.bot = _FakeBot()
            self.message_obj = _MsgObj(
                message=components,
                raw_message=raw_message or {"sender": {"role": "admin"}},
            )

        def get_message_str(self) -> str:
            return self.message_str

        def get_sender_id(self) -> str:
            return "u-admin"

        def is_admin(self) -> bool:
            return True

        def plain_result(self, text: str) -> str:
            return text

    plugin = SowingDiscordPlugin(
        context=None,
        config={
            "official_hub_enabled": True,
            "official_hub_url": origin,
            "local_onebot_groups": ["30001"],
            "local_emoji_threshold": 2,
            "submit_user_cooldown_sec": 0,
            "submit_group_cooldown_sec": 0,
        },
        data_dir=tmp_path / "p_cmd",
        start_background_tasks=False,
    )
    plugin.submit_handler._media_fetcher = lambda _url: asyncio.sleep(  # type: ignore[union-attr,assignment]
        0, result=(b"\x89PNG\r\n\x1a\nQUOTED", "quoted.png", "image/png")
    )

    try:
        ev_admin = _AstrEventSim(
            "史库 屏蔽 添加 剧透 猎奇", [Plain("/史库 屏蔽 添加 剧透 猎奇")]
        )
        replies = [r async for r in plugin.cmd_admin(ev_admin, "屏蔽")]
        assert "剧透" in replies[0] and "猎奇" in replies[0]
        assert plugin.db.get_group_settings("aiocqhttp:GroupMessage:30001")[
            "blocked_tags"
        ] == ["剧透", "猎奇"]

        quoted_reply = Reply(
            id="9001",
            chain=[
                Plain("群友把显卡水冷接到了自来水管上"),
                astrbot_compat.build_url_image(f"{origin}/quoted.png"),
            ],
        )
        ev_sub = _AstrEventSim(
            "投稿 #沙雕 #群聊 绝世好活",
            [quoted_reply, Plain("/投稿 #沙雕 #群聊 绝世好活")],
        )
        sub_out = [r async for r in plugin.cmd_submit(ev_sub, "#沙雕")]
        assert "投稿成功" in sub_out[0]
        assert submissions[0]["tags"] == ["沙雕", "群聊"]
        assert submissions[0]["title"] == "绝世好活"
        assert submissions[0]["blocks"][0] == {
            "type": "text",
            "text": "群友把显卡水冷接到了自来水管上",
        }
        assert submissions[0]["blocks"][1] == {"type": "image", "media_id": "m-1"}

        ev_fwd_sub = _AstrEventSim(
            "投稿 #聊天记录 逆天对话",
            [
                Reply(id="9002", chain=[Forward(id="fwd-777")]),
                Plain("/投稿 #聊天记录 逆天对话"),
            ],
        )
        sub_fwd_out = [r async for r in plugin.cmd_submit(ev_fwd_sub, "#聊天记录")]
        assert "投稿成功" in sub_fwd_out[0]
        chat_blocks = [
            b for b in submissions[1]["blocks"] if b["type"] == "chat_record"
        ]
        assert len(chat_blocks) == 1
        assert [m["sender_alias"] for m in chat_blocks[0]["messages"]] == [
            "群友A",
            "群友B",
        ]
        assert "张三" not in json.dumps(chat_blocks[0], ensure_ascii=False)

        ev_nodes = _AstrEventSim(
            "投稿 #记录",
            [
                Nodes(
                    nodes=[
                        Node(content=[Plain("节点A内容")], name="真实昵称A", uin="123456"),
                        Node(content=[Plain("节点B内容")], name="真实昵称B", uin="654321"),
                    ]
                ),
                Plain("/投稿 #记录"),
            ],
        )
        parts_nodes = await extract_submission_parts_async(ev_nodes)
        assert len(parts_nodes["chat_nodes"]) == 2
        assert parts_nodes["text"] == ""

        notice_ev = _AstrEventSim(
            "",
            [],
            raw_message={
                "post_type": "notice",
                "notice_type": "group_msg_emoji_like",
                "group_id": 30001,
                "message_id": 88801,
                "user_id": 222333,
                "likes": [{"emoji_id": "128077", "count": 2}],
                "is_add": True,
            },
        )
        await plugin.on_group_message(notice_ev)
        air = plugin.air_reader.evaluate("aiocqhttp:GroupMessage:30001")
        assert air.human_msgs_today == 0
        assert plugin.db.get_stats()["cached_items"] == 1
    finally:
        await plugin.terminate()
        await runner.cleanup()


@pytest.mark.asyncio
async def test_qq_official_passive_delivery_webp_transcode_url_defang_and_openid_routing(
    tmp_path: Path,
) -> None:
    app = web.Application()
    buf = io.BytesIO()
    PILImage.new("RGB", (10, 10), color=(90, 160, 230)).save(buf, format="WEBP")
    webp_bytes = buf.getvalue()

    async def h_img(_r: web.Request) -> web.Response:
        return web.Response(body=webp_bytes, content_type="image/webp")

    app.router.add_get("/slice.webp", h_img)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
    origin = f"http://127.0.0.1:{port}"

    @dataclass
    class _Meta:
        id: str
        name: str

    class _FakePlatform:
        def __init__(self, pid: str, name: str):
            self._meta = _Meta(id=pid, name=name)

        def meta(self) -> _Meta:
            return self._meta

    plat_onebot = _FakePlatform("napcat_1", "aiocqhttp")
    plat_qq_off = _FakePlatform("qq_bot_pro", "qq_official")
    plat_weixin = _FakePlatform("wx_personal", "weixin_oc")

    proactive_sent: list[tuple[str, Any]] = []

    class _CtxMixed:
        platform_manager = SimpleNamespace(
            get_insts=lambda: [plat_onebot, plat_qq_off, plat_weixin]
        )

        def get_platform_inst(self, pid: str) -> Any:
            for p in (plat_onebot, plat_qq_off, plat_weixin):
                if p.meta().id == pid:
                    return p
            return None

        async def send_message(self, umo: str, chain: Any) -> bool:
            proactive_sent.append((umo, chain))
            return True

    ctx = _CtxMixed()

    # 1. 32-char hex group_openid routes automatically to qq_official (`qq_bot_pro`), while numeric ID routes to OneBot
    hex_openid = "9E8F7A6B5C4D3E2F1A0B9C8D7E6F5A4B"
    assert (
        resolve_session_umo(hex_openid, context=ctx)
        == f"qq_bot_pro:GroupMessage:{hex_openid}"
    )
    assert (
        resolve_session_umo("123456789", context=ctx)
        == "napcat_1:GroupMessage:123456789"
    )
    assert detect_platform_type(hex_openid, context=None) == "qq_official"

    # 2. QQ Guild channel admin recognition (`raw_message.member.roles`) & QQ Official mention stripping
    guild_event = SimpleNamespace(
        unified_msg_origin="qq_bot_pro:GroupMessage:channel_77",
        message_str='<qqbot-at-user id="bot123" /> /史库 屏蔽 添加 剧透',
        role="member",
        is_admin=lambda: False,
        get_sender_id=lambda: "guild_user_1",
        message_obj=SimpleNamespace(
            sender=SimpleNamespace(user_id="guild_user_1", role=""),
            raw_message=SimpleNamespace(
                member=SimpleNamespace(roles=["1", "5"])  # 5 = 子频道管理员
            ),
        ),
    )
    assert astrbot_compat.is_group_or_bot_admin(guild_event, context=ctx) is True
    assert (
        astrbot_compat.extract_command_tail(guild_event, ("史库",))
        == "屏蔽 添加 剧透"
    )

    # 3. Passive `event.send` reuse on `qq_official` + WebP->JPG local transcode + `send_buffer` preservation + URL defang retry
    cache = MediaCache(tmp_path / "qq_off_cache", trusted_origins=[origin])
    sink = AstrBotSink(
        context=ctx,
        media_cache=cache,
        qq_native_forward=True,  # Must NOT try OneBot forward on qq_official!
        trusted_origins=[origin],
    )

    event_sent_chains: list[Any] = []
    reject_raw_url_once = True

    class _FakeQQOfficialEvent:
        def __init__(self) -> None:
            self.unified_msg_origin = f"qq_bot_pro:GroupMessage:{hex_openid}"
            self.send_buffer = "preserved_stream_buffer"
            self._extras: dict[str, Any] = {}

        def get_platform_name(self) -> str:
            return "qq_official"

        def get_extra(self, key: str, default: Any = None) -> Any:
            return self._extras.get(key, default)

        def set_extra(self, key: str, val: Any) -> None:
            self._extras[key] = val

        async def send(self, chain: Any) -> None:
            nonlocal reject_raw_url_once
            for comp in chain.chain:
                if (
                    isinstance(comp, Plain)
                    and "https://" in comp.text
                    and reject_raw_url_once
                ):
                    reject_raw_url_once = False
                    raise RuntimeError("code=40054010 不允许发送未备案URL")
            event_sent_chains.append(chain)

    monkeypatch_event = _FakeQQOfficialEvent()

    try:
        chat_and_link_item = MemeItem(
            id="qq-off-1",
            blocks=[
                MemeBlock(
                    type="chat_record",
                    rendered_images=[RenderedImage(url=f"{origin}/slice.webp")],
                    messages=[
                        ChatMessageNode(
                            sender_alias="群友A",
                            content=[ChatContentPart(type="text", text="官方Bot也能发切片")],
                        )
                    ],
                ),
                MemeBlock(
                    type="video_link",
                    platform="bilibili",
                    title="好活视频",
                    url="https://www.bilibili.com/video/BV1xx411c7mD",
                ),
            ],
        )

        # Manual command trigger (`event` provided) -> reuses `event.send`, does NOT call `ctx.send_message`!
        res_passive = await sink.deliver(
            chat_and_link_item,
            monkeypatch_event.unified_msg_origin,
            commentary="AI暖场吐槽",
            event=monkeypatch_event,
        )
        assert res_passive.ok is True
        assert res_passive.used_native_forward is False
        assert len(proactive_sent) == 0
        assert len(event_sent_chains) == 1
        assert monkeypatch_event.send_buffer == "preserved_stream_buffer"

        delivered_chain = event_sent_chains[0]
        assert delivered_chain.use_markdown_ is False
        img_comps = [
            c for c in delivered_chain.chain if type(c).__name__.lower() == "image"
        ]
        assert len(img_comps) == 1
        local_jpg = extract_image_local_path(img_comps[0])
        assert local_jpg is not None and local_jpg.exists() and local_jpg.suffix == ".jpg"

        # Verify raw URL was automatically defanged on retry after `不允许发送未备案URL`!
        plain_texts = [
            c.text for c in delivered_chain.chain if isinstance(c, Plain)
        ]
        assert any("www(.)bilibili(.)com/video/BV1xx411c7mD" in t for t in plain_texts)
        assert not any("https://" in t for t in plain_texts)

        # Ambient proactive delivery (`event=None`) -> routes via `ctx.send_message` with `use_markdown_ = False`,
        # and `weixin_oc` also downloads & transcodes WebP -> local `.jpg`!
        simple_webp_item = MemeItem(
            id="wx-oc-1",
            blocks=[MemeBlock(type="image", url=f"{origin}/slice.webp", mime="image/webp")],
        )
        res_proactive_qq = await sink.deliver(
            simple_webp_item, f"qq_bot_pro:GroupMessage:{hex_openid}"
        )
        assert res_proactive_qq.ok is True
        assert len(proactive_sent) == 1
        assert proactive_sent[0][1].use_markdown_ is False

        res_wx_oc = await sink.deliver(
            simple_webp_item, "wx_personal:GroupMessage:wx_room_1"
        )
        assert res_wx_oc.ok is True
        wx_jpg = extract_image_local_path(proactive_sent[1][1].chain[0])
        assert wx_jpg is not None and wx_jpg.exists() and wx_jpg.suffix == ".jpg"

        # 4. `/史库 状态` & unauthorized hint on `qq_official` defang URLs and show OpenID guidance
        plugin = SowingDiscordPlugin(
            context=ctx,
            config={"official_hub_enabled": False},
            data_dir=tmp_path / "p_qq_off",
            start_background_tasks=False,
        )
        try:
            status_text = plugin.admin_handler.handle(
                f"qq_bot_pro:GroupMessage:{hex_openid}",
                "状态",
                is_authorized=False,
                platform_name="qq_official",
            )
            assert "banshi(.)ankaanka(.)org" in status_text
            assert "https://" not in status_text

            unauth_text = plugin.admin_handler.handle(
                f"qq_bot_pro:GroupMessage:{hex_openid}",
                "开关 关",
                is_authorized=False,
                platform_name="qq_official",
            )
            assert "OpenID" in unauth_text and "admins_id" in unauth_text
        finally:
            await plugin.terminate()
    finally:
        await cache.close()
        await runner.cleanup()
