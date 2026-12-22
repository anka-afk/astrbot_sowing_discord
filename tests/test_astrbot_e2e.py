"""真实 AstrBot (>= 4.28.2 ~ 4.30.0+) 运行时全链路端到端集成测试。

覆盖完整宿主生命周期与业务数据流：
1. `PluginManager.load()` 真实校验 `metadata.yaml` (`astrbot_version: ">=4.28.2"`) 并无警告加载插件；
2. 磁盘 `utf-8-sig` BOM 旧版 v1 配置在 `AstrBotConfig` 裁剪前无损预迁移至 v2；
3. 真实 HTTP Hub（PoW 注册、`/feed` 增量拉取、`/submissions/media` + `/submissions` 两步投稿、
   `/feedback/batch` 众包反馈上报）+ 真实 HTTP RSS 源同步；
4. 真实 `AiocqhttpAdapter`（自定义 `platform_id="qq_napcat"`）+ 9 阶段 `PipelineScheduler`
   依次调度 `/史库 屏蔽 添加`、`/来坨史`（含宿主 `Provider` AI 锐评与 `bot_msg_id` 捕获）、
   `/搬史`（QQ 原生合并转发）、引用关键词反馈、`notice.group_msg_emoji_like` 表情贴纸通知、
   `/烂史` 举报、本地源群高赞自动入库、`AirReader` 五态读空气破冰推送、引用图文 `/投稿`
   （同时覆盖 v4.28.2 远程 URL 与 v4.30+ `PreProcessStage` 落盘 `data/temp` 两种形态）；
5. 通过 `astrbot_compat.reload_plugin` / `PluginManager.reload()` 热重载插件并优雅 `terminate()`。
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
import inspect
import io
import json
from pathlib import Path
import shutil
import sys
from typing import Any, Optional
import warnings

from aiohttp import web
from PIL import Image as PILImage
import pytest

import astrbot_compat
from astrbot_compat import ASTRBOT_AVAILABLE
from sources.hub_source import verify_pow


@pytest.mark.skipif(
    not ASTRBOT_AVAILABLE,
    reason="真实 AstrBot 运行时端到端测试仅在安装 AstrBot 的环境中执行",
)
@pytest.mark.asyncio
async def test_real_astrbot_full_end_to_end_pipeline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from aiocqhttp import Event as CQEvent
    from astrbot.core.astrbot_config_mgr import AstrBotConfigManager
    from astrbot.core.config.astrbot_config import AstrBotConfig as RealAstrBotConfig
    from astrbot.core.conversation_mgr import ConversationManager
    from astrbot.core.db.sqlite import SQLiteDatabase
    from astrbot.core.persona_mgr import PersonaManager
    from astrbot.core.pipeline.context import PipelineContext
    from astrbot.core.pipeline.scheduler import PipelineScheduler
    from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_platform_adapter import (
        AiocqhttpAdapter,
    )
    from astrbot.core.platform_message_history_mgr import PlatformMessageHistoryManager
    from astrbot.core.provider.entities import (
        LLMResponse,
        ProviderMetaData,
        ProviderType,
    )
    from astrbot.core.provider.provider import Provider
    from astrbot.core.star.context import Context as RealContext
    from astrbot.core.star.star import star_map, star_registry
    from astrbot.core.star.star_handler import star_handlers_registry
    from astrbot.core.star.star_manager import PluginManager
    from astrbot.core.umop_config_router import UmopConfigRouter
    from astrbot.core.utils.shared_preferences import SharedPreferences

    # 1. 启动本地真实 HTTP Hub + RSS 服务器
    png_buf = io.BytesIO()
    PILImage.new("RGB", (12, 12), color=(40, 120, 220)).save(png_buf, format="PNG")
    png_bytes = png_buf.getvalue()

    hub_state: dict[str, Any] = {
        "registered": 0,
        "uploads": [],
        "submissions": [],
        "feedback_batches": [],
        "origin": "",
    }
    app = web.Application()

    async def h_meta(_r: web.Request) -> web.Response:
        return web.json_response(
            {
                "hub_id": "official-main",
                "hub_name": "E2E Official Hub",
                "schema_version": "1.0",
                "capabilities": {"video_file": False, "feedback": True},
                "limits": {
                    "max_image_bytes": 10_485_760,
                    "max_gif_bytes": 5_242_880,
                    "max_images_per_submission": 9,
                    "max_chat_nodes": 20,
                    "max_chat_depth": 1,
                },
                "tags": ["沙雕", "聊天记录"],
            }
        )

    async def h_chal(_r: web.Request) -> web.Response:
        return web.json_response(
            {
                "challenge_id": "e2e-chal",
                "nonce_prefix": "e2e-pow",
                "difficulty_bits": 6,
                "expires_at": "2099-01-01T00:00:00Z",
            }
        )

    async def h_reg(req: web.Request) -> web.Response:
        body = await req.json()
        assert verify_pow("e2e-pow", body["solution"], difficulty_bits=6)
        hub_state["registered"] += 1
        return web.json_response(
            {"instance_id": "e2e-inst", "instance_token": "e2e-tok"}
        )

    async def h_feed(_r: web.Request) -> web.Response:
        orig = hub_state["origin"]
        return web.json_response(
            {
                "items": [
                    {
                        "schema_version": "1.0",
                        "id": "01JE2EIMAGE",
                        "seq": 1,
                        "hub_id": "official-main",
                        "title": "端到端图文好活",
                        "summary": "程序员把注释写成了小说",
                        "tags": ["沙雕"],
                        "nsfw_level": 0,
                        "score": 99.0,
                        "blocks": [
                            {"type": "text", "text": "看看这段祖传代码注释"},
                            {
                                "type": "image",
                                "url": f"{orig}/media/meme1.png",
                                "mime": "image/png",
                            },
                        ],
                    },
                    {
                        "schema_version": "1.0",
                        "id": "01JE2ECHAT",
                        "seq": 2,
                        "hub_id": "official-main",
                        "title": "端到端群聊记录",
                        "summary": "甲乙群友关于午饭的哲学辩论",
                        "tags": ["聊天记录"],
                        "nsfw_level": 0,
                        "score": 88.0,
                        "blocks": [
                            {
                                "type": "chat_record",
                                "rendered_images": [
                                    {
                                        "url": f"{orig}/media/slice.png",
                                        "mime": "image/png",
                                    }
                                ],
                                "messages": [
                                    {
                                        "sender_alias": "群友A",
                                        "content": [{"type": "text", "text": "中午吃啥"}],
                                    },
                                    {
                                        "sender_alias": "群友B",
                                        "content": [{"type": "text", "text": "吃空气"}],
                                    },
                                ],
                            }
                        ],
                    },
                ],
                "tombstones": [],
                "next_seq": 3,
                "has_more": False,
            },
            headers={"ETag": '"e2e-v1"'},
        )

    async def h_random(_r: web.Request) -> web.Response:
        return web.json_response({"items": []})

    async def h_upload(req: web.Request) -> web.Response:
        assert req.headers.get("Authorization") == "Bearer e2e-tok"
        reader = await req.multipart()
        fld = await reader.next()
        assert fld is not None
        hub_state["uploads"].append(await fld.read())
        return web.json_response(
            {"media_id": f"e2e-m-{len(hub_state['uploads'])}", "duplicate": False}
        )

    async def h_sub(req: web.Request) -> web.Response:
        assert req.headers.get("Authorization") == "Bearer e2e-tok"
        body = await req.json()
        hub_state["submissions"].append(body)
        return web.json_response(
            {
                "submission_id": f"e2e-sub-{len(hub_state['submissions'])}",
                "status": "pending",
            }
        )

    async def h_fb(req: web.Request) -> web.Response:
        assert req.headers.get("Authorization") == "Bearer e2e-tok"
        body = await req.json()
        hub_state["feedback_batches"].append(body["events"])
        return web.json_response({"accepted": len(body["events"])})

    async def h_media(_r: web.Request) -> web.Response:
        return web.Response(body=png_bytes, content_type="image/png")

    async def h_rss(_r: web.Request) -> web.Response:
        orig = hub_state["origin"]
        xml = f"""<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0"><channel><title>E2E RSS</title>
          <item><title>RSS好活</title><guid>rss-1</guid><description>RSS内容&lt;img src="{orig}/media/meme1.png"/&gt;</description></item>
        </channel></rss>"""
        return web.Response(text=xml, content_type="application/xml")

    app.router.add_get("/api/v1/meta", h_meta)
    app.router.add_get("/api/v1/instances/challenge", h_chal)
    app.router.add_post("/api/v1/instances/register", h_reg)
    app.router.add_get("/api/v1/feed", h_feed)
    app.router.add_get("/api/v1/items/random", h_random)
    app.router.add_post("/api/v1/submissions/media", h_upload)
    app.router.add_post("/api/v1/submissions", h_sub)
    app.router.add_post("/api/v1/feedback/batch", h_fb)
    app.router.add_get("/media/{name}", h_media)
    app.router.add_get("/rss.xml", h_rss)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
    origin = f"http://127.0.0.1:{port}"
    hub_state["origin"] = origin

    # 2. 构建隔离的 AstrBot 工作目录并写入待迁移的 v1 磁盘配置文件
    astrbot_root = tmp_path / "astrbot_runtime"
    (astrbot_root / "data" / "plugins").mkdir(parents=True, exist_ok=True)
    (astrbot_root / "data" / "config").mkdir(parents=True, exist_ok=True)
    (astrbot_root / "data" / "temp").mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("ASTRBOT_ROOT", str(astrbot_root))
    monkeypatch.syspath_prepend(str(astrbot_root))

    plugin_src_root = Path(__file__).resolve().parent.parent
    plugin_dst = astrbot_root / "data" / "plugins" / "astrbot_sowing_discord"
    shutil.copytree(
        plugin_src_root,
        plugin_dst,
        ignore=shutil.ignore_patterns(
            ".git", ".venv", "__pycache__", ".pytest_cache", "tests"
        ),
    )

    v1_plus_e2e_cfg = {
        "banshi_target_list": ["800001"],
        "banshi_group_list": ["900001"],
        "banshi_cooldown_minutes": 60,
        "banshi_emoji_threshold": 2,
        "official_hub_enabled": True,
        "official_hub_url": origin,
        "rss_sources": [f"{origin}/rss.xml"],
        "llm_comment_prob": 1.0,
        "qq_native_forward": True,
        "quiet_hours": "00:00-00:00",
    }
    (astrbot_root / "data" / "config" / "astrbot_sowing_discord_config.json").write_text(
        json.dumps(v1_plus_e2e_cfg, ensure_ascii=False),
        encoding="utf-8-sig",
    )

    # 3. 初始化真实 AstrBot 核心组件、Provider、AiocqhttpAdapter(id='qq_napcat') 与 PluginManager
    event_queue: asyncio.Queue[Any] = asyncio.Queue()
    core_cfg = RealAstrBotConfig(
        config_path=str(astrbot_root / "data" / "cmd_config.json")
    )
    core_cfg["admins_id"] = ["999000"]
    core_cfg["wake_prefix"] = ["/"]
    core_cfg["provider_settings"]["enable"] = False

    astr_db = SQLiteDatabase(str(astrbot_root / "data" / "astrbot_e2e.db"))
    await astr_db.initialize()

    local_sp = SharedPreferences(db_helper=astr_db)
    await local_sp.initialize()
    import astrbot.core as core_mod
    import astrbot.core.star.star_manager as sm_mod

    monkeypatch.setattr(sm_mod, "sp", local_sp)
    if hasattr(core_mod, "sp"):
        monkeypatch.setattr(core_mod, "sp", local_sp, raising=False)

    ucr = UmopConfigRouter(sp=local_sp)
    await ucr.initialize()
    cfg_mgr = AstrBotConfigManager(default_config=core_cfg, ucr=ucr, sp=local_sp)
    await cfg_mgr.initialize()

    if len(inspect.signature(ConversationManager).parameters) >= 2:
        conv_mgr = ConversationManager(astr_db, cfg_mgr)
    else:
        conv_mgr = ConversationManager(astr_db)  # type: ignore[call-arg]
    hist_mgr = PlatformMessageHistoryManager(astr_db)
    persona_mgr = PersonaManager(astr_db, cfg_mgr)
    await persona_mgr.initialize()

    class _E2EProvider(Provider):
        def __init__(self) -> None:
            super().__init__(
                provider_config={
                    "id": "e2e_mock_llm",
                    "type": "openai_chat_completion",
                    "model": "mock-gpt",
                },
                provider_settings={},
            )

        def get_current_key(self) -> str:
            return "sk-mock"

        def set_key(self, key: str) -> None:
            pass

        def get_models(self) -> list[str]:
            return ["mock-gpt"]

        async def text_chat(
            self, prompt: str | None = None, **kwargs: Any
        ) -> LLMResponse:
            return LLMResponse(
                role="assistant", completion_text="AI锐评：这段注释堪称当代文学巅峰"
            )

        def meta(self) -> ProviderMetaData:
            return ProviderMetaData(
                id="e2e_mock_llm",
                model="mock-gpt",
                type="openai_chat_completion",
                provider_type=ProviderType.CHAT_COMPLETION,
            )

    e2e_prov = _E2EProvider()

    class _LightweightProviderManager:
        def __init__(self, prov: Provider) -> None:
            from astrbot.core.provider.register import llm_tools

            self.prov = prov
            self.provider_insts = [prov]
            self.tts_provider_insts: list[Any] = []
            self.stt_provider_insts: list[Any] = []
            self.embedding_provider_insts: list[Any] = []
            self.inst_map = {prov.meta().id: prov}
            self.llm_tools = llm_tools

        async def get_provider_by_id(self, pid: str) -> Optional[Provider]:
            return self.inst_map.get(pid)

        def get_using_provider(
            self, provider_type: Any = None, umo: Optional[str] = None, **_kw: Any
        ) -> Optional[Provider]:
            if provider_type in (None, ProviderType.CHAT_COMPLETION):
                return self.prov
            return None

        async def get_using_provider_async(
            self, provider_type: Any = None, umo: Optional[str] = None, **_kw: Any
        ) -> Optional[Provider]:
            if provider_type in (None, ProviderType.CHAT_COMPLETION):
                return self.prov
            return None

    onebot_adapter = AiocqhttpAdapter(
        platform_config={
            "id": "qq_napcat",
            "type": "aiocqhttp",
            "enable": True,
            "ws_reverse_host": "127.0.0.1",
            "ws_reverse_port": 61999,
        },
        platform_settings={},
        event_queue=event_queue,
    )
    onebot_calls: list[tuple[str, dict[str, Any]]] = []

    async def _mock_onebot_call_action(action: str, **params: Any) -> dict[str, Any]:
        onebot_calls.append((action, params))
        if action == "send_group_msg":
            return {"message_id": 50000 + len(onebot_calls)}
        if action == "send_group_forward_msg":
            return {"message_id": 60000 + len(onebot_calls)}
        if action == "get_msg":
            mid = int(params["message_id"])
            if mid == 70001:
                return {
                    "time": 1700000000,
                    "self_id": 10000,
                    "post_type": "message",
                    "message_type": "group",
                    "sub_type": "normal",
                    "message_id": 70001,
                    "group_id": 800001,
                    "user_id": 333444,
                    "sender": {
                        "user_id": 333444,
                        "nickname": "群友原帖人",
                        "role": "member",
                    },
                    "message": [
                        {"type": "text", "data": {"text": "被引用的绝世好活正文"}},
                        {
                            "type": "image",
                            "data": {
                                "url": f"{origin}/media/meme1.png",
                                "file": "meme1.png",
                            },
                        },
                    ],
                }
            if mid == 70002:
                return {
                    "message_id": 70002,
                    "message": [{"type": "text", "data": {"text": "本地源群高赞神评"}}],
                }
            return {
                "time": 1700000000,
                "self_id": 10000,
                "post_type": "message",
                "message_type": "group",
                "sub_type": "normal",
                "message_id": mid,
                "group_id": 800001,
                "user_id": 10000,
                "sender": {"user_id": 10000, "nickname": "Bot", "role": "member"},
                "message": [{"type": "text", "data": {"text": "bot sent meme"}}],
            }
        return {}

    monkeypatch.setattr(onebot_adapter.bot, "call_action", _mock_onebot_call_action)

    # 允许 AstrBot 自身 MediaResolver 在测试中解析本地回环测试服图片
    from astrbot.core.utils import media_utils

    if hasattr(media_utils, "MediaResolver"):
        _orig_to_base64 = media_utils.MediaResolver.to_base64
        _orig_to_path = media_utils.MediaResolver.to_path

        async def _patched_to_base64(self: Any, *a: Any, **kw: Any) -> str:
            import base64

            if str(getattr(self, "source", "")).startswith(origin):
                return base64.b64encode(png_bytes).decode("ascii")
            return await _orig_to_base64(self, *a, **kw)

        async def _patched_to_path(self: Any, *a: Any, **kw: Any) -> str:
            if str(getattr(self, "source", "")).startswith(origin):
                temp_img = astrbot_root / "data" / "temp" / "e2e_materialized.png"
                temp_img.parent.mkdir(parents=True, exist_ok=True)
                temp_img.write_bytes(png_bytes)
                return str(temp_img.resolve())
            return await _orig_to_path(self, *a, **kw)

        monkeypatch.setattr(media_utils.MediaResolver, "to_base64", _patched_to_base64)
        monkeypatch.setattr(media_utils.MediaResolver, "to_path", _patched_to_path)

    class _FakePlatformMgr:
        platform_insts = [onebot_adapter]

        def get_insts(self) -> list[Any]:
            return self.platform_insts

    real_ctx = RealContext(
        event_queue=event_queue,
        config=core_cfg,
        db=astr_db,
        provider_manager=_LightweightProviderManager(e2e_prov),  # type: ignore[arg-type]
        platform_manager=_FakePlatformMgr(),
        conversation_manager=conv_mgr,
        message_history_manager=hist_mgr,
        persona_manager=persona_mgr,
        astrbot_config_mgr=cfg_mgr,
        knowledge_base_manager=None,  # type: ignore[arg-type]
        cron_manager=None,  # type: ignore[arg-type]
    )

    saved_star_map = dict(star_map)
    saved_star_reg = list(star_registry)
    saved_handlers = list(star_handlers_registry)
    star_map.clear()
    star_registry.clear()
    star_handlers_registry.clear()

    pm = PluginManager(context=real_ctx, config=core_cfg)
    pm.plugin_store_path = str(astrbot_root / "data" / "plugins")
    pm.plugin_config_path = str(astrbot_root / "data" / "config")

    # 兼容 v4.28.2（无 agent_runtimes 参数）与 v4.30+（含 agent_runtimes 参数）的 PipelineContext
    pipe_kwargs: dict[str, Any] = {
        "astrbot_config": core_cfg,
        "plugin_manager": pm,
        "astrbot_config_id": "default",
        "db_helper": astr_db,
    }
    if "agent_runtimes" in inspect.signature(PipelineContext).parameters:
        pipe_kwargs["agent_runtimes"] = {"astrbot": object()}

    pipe_ctx = PipelineContext(**pipe_kwargs)
    scheduler = PipelineScheduler(pipe_ctx)
    await scheduler.initialize()

    async def _dispatch_onebot_payload(payload: dict[str, Any]) -> Any:
        cq_ev = CQEvent.from_payload(payload)
        assert cq_ev is not None
        abm = await onebot_adapter.convert_message(cq_ev)
        assert abm is not None
        astr_ev = onebot_adapter.create_event(abm)
        await scheduler.execute(astr_ev)
        return astr_ev

    try:
        # 4. 通过真实 PluginManager.load() 加载插件，校验 >=4.28.2 约束且零弃用警告
        with warnings.catch_warnings(record=True) as load_warnings:
            warnings.simplefilter("always")
            ok, err = await pm.load(specified_dir_name="astrbot_sowing_discord")
        assert ok is True, f"PluginManager.load failed: {err} | {pm.failed_plugin_dict}"
        plugin_dep_warnings = [
            w
            for w in load_warnings
            if issubclass(w.category, DeprecationWarning)
            and "sowing_discord" in str(w.filename)
        ]
        assert plugin_dep_warnings == []

        loaded_meta = real_ctx.get_registered_star("astrbot_sowing_discord")
        assert loaded_meta is not None and loaded_meta.activated is True
        assert loaded_meta.logo_path and Path(loaded_meta.logo_path).name == "logo.png"
        live_plugin = loaded_meta.star_cls
        assert live_plugin is not None

        assert live_plugin.migration_report.migrated is True
        assert live_plugin.config["target_groups"] == ["800001"]
        assert live_plugin.config["local_onebot_groups"] == ["900001"]
        assert live_plugin.config["cooldown_sec"] == 3600
        assert len(live_plugin._bg_tasks) == 3

        # 5. 同步 Hub + RSS 内容源
        await live_plugin.sync_all_sources()
        assert hub_state["registered"] == 1
        assert live_plugin.db.get_stats()["cached_items"] >= 3

        # 6. 多词指令 `/史库 屏蔽 添加 恐怖 政治`
        await _dispatch_onebot_payload(
            {
                "time": 1700000010,
                "self_id": 10000,
                "post_type": "message",
                "message_type": "group",
                "sub_type": "normal",
                "message_id": 101,
                "group_id": 800001,
                "user_id": 999000,
                "sender": {"user_id": 999000, "nickname": "Admin", "role": "owner"},
                "message": [{"type": "text", "data": {"text": "/史库 屏蔽 添加 恐怖 政治"}}],
            }
        )
        grp_cfg = live_plugin.db.get_group_settings("qq_napcat:GroupMessage:800001")
        assert grp_cfg["blocked_tags"] == ["恐怖", "政治"]
        assert any(
            c[0] == "send_group_msg"
            and any(
                "已添加屏蔽标签" in seg.get("data", {}).get("text", "")
                for seg in c[1].get("message", [])
            )
            for c in onebot_calls
        )

        # 7. `/来坨史 沙雕` -> AI 锐评 + 图片投递 + `bot_msg_id` 捕获
        calls_before_pull = len(onebot_calls)
        await _dispatch_onebot_payload(
            {
                "time": 1700000020,
                "self_id": 10000,
                "post_type": "message",
                "message_type": "group",
                "sub_type": "normal",
                "message_id": 102,
                "group_id": 800001,
                "user_id": 999000,
                "sender": {"user_id": 999000, "nickname": "Admin", "role": "owner"},
                "message": [{"type": "text", "data": {"text": "/来坨史 沙雕"}}],
            }
        )
        pull_calls = onebot_calls[calls_before_pull:]
        assert any(c[0] == "send_group_msg" for c in pull_calls)
        sent_msg_id = str(50000 + calls_before_pull + 1)
        sent_row = live_plugin.db.find_sent_by_bot_msg_id(
            "qq_napcat:GroupMessage:800001", sent_msg_id
        )
        assert sent_row is not None
        assert sent_row["item_uid"] == "hub:official-main:01JE2EIMAGE"
        pull_segments = pull_calls[0][1]["message"]
        assert any(
            "AI锐评" in seg.get("data", {}).get("text", "") for seg in pull_segments
        )

        # 8. `/搬史 聊天记录` -> 自定义 `qq_napcat` 适配器原生合并转发
        calls_before_fwd = len(onebot_calls)
        await _dispatch_onebot_payload(
            {
                "time": 1700000030,
                "self_id": 10000,
                "post_type": "message",
                "message_type": "group",
                "sub_type": "normal",
                "message_id": 103,
                "group_id": 800001,
                "user_id": 999000,
                "sender": {"user_id": 999000, "nickname": "Admin", "role": "owner"},
                "message": [{"type": "text", "data": {"text": "/搬史 聊天记录"}}],
            }
        )
        fwd_calls = onebot_calls[calls_before_fwd:]
        assert any(c[0] == "send_group_forward_msg" for c in fwd_calls)

        # 9. 引用关键词回复 + 表情贴纸通知 + `/烂史` 举报 -> 批量反馈刷新至 Hub
        await _dispatch_onebot_payload(
            {
                "time": 1700000040,
                "self_id": 10000,
                "post_type": "message",
                "message_type": "group",
                "sub_type": "normal",
                "message_id": 104,
                "group_id": 800001,
                "user_id": 111222,
                "sender": {"user_id": 111222, "nickname": "User1", "role": "member"},
                "message": [
                    {"type": "reply", "data": {"id": sent_msg_id}},
                    {"type": "text", "data": {"text": "哈哈笑死太典了"}},
                ],
            }
        )
        await _dispatch_onebot_payload(
            {
                "time": 1700000045,
                "self_id": 10000,
                "post_type": "notice",
                "notice_type": "group_msg_emoji_like",
                "group_id": 800001,
                "user_id": 222333,
                "message_id": int(sent_msg_id),
                "likes": [{"emoji_id": "128077", "count": 1}],
                "is_add": True,
            }
        )
        await _dispatch_onebot_payload(
            {
                "time": 1700000050,
                "self_id": 10000,
                "post_type": "message",
                "message_type": "group",
                "sub_type": "normal",
                "message_id": 105,
                "group_id": 800001,
                "user_id": 444555,
                "sender": {"user_id": 444555, "nickname": "User3", "role": "member"},
                "message": [
                    {"type": "reply", "data": {"id": sent_msg_id}},
                    {"type": "text", "data": {"text": "/烂史 火星 重复了"}},
                ],
            }
        )
        flushed = await live_plugin.feedback_collector.flush(live_plugin.hub_sources)
        assert flushed == {"official-main": 3}
        assert len(hub_state["feedback_batches"]) == 1
        assert sorted(e["action"] for e in hub_state["feedback_batches"][0]) == [
            "like",
            "like",
            "report",
        ]
        rep_ev = [
            e for e in hub_state["feedback_batches"][0] if e["action"] == "report"
        ][0]
        assert rep_ev["reason"] == "duplicate"

        # 10. 本地源群 `900001` 表情达标自动拉取单条原消息入库
        cached_before_local = live_plugin.db.get_stats()["cached_items"]
        await _dispatch_onebot_payload(
            {
                "time": 1700000055,
                "self_id": 10000,
                "post_type": "notice",
                "notice_type": "group_msg_emoji_like",
                "group_id": 900001,
                "user_id": 777888,
                "message_id": 70002,
                "likes": [{"emoji_id": "128077", "count": 2}],
                "is_add": True,
            }
        )
        assert live_plugin.db.get_stats()["cached_items"] == cached_before_local + 1

        # 11. 读空气主动破冰（裸群号 `800001` 自动路由至 `qq_napcat:GroupMessage:800001`）
        live_plugin.db.upsert_group_settings(
            "qq_napcat:GroupMessage:800001",
            defaults=live_plugin.default_group_settings,
            cooldown_sec=0,
        )
        twenty_min_ago = (datetime.now() - timedelta(minutes=20)).timestamp()
        live_plugin.air_reader._groups.clear()
        live_plugin.air_reader.record_human_message(
            "qq_napcat:GroupMessage:800001", now_ts=twenty_min_ago
        )
        ambient_delivered = await live_plugin.run_ambient_tick()
        assert ambient_delivered == ["qq_napcat:GroupMessage:800001"]

        # 12. 引用图文 `/投稿 #沙雕 #E2E 绝世好活`
        await _dispatch_onebot_payload(
            {
                "time": 1700000060,
                "self_id": 10000,
                "post_type": "message",
                "message_type": "group",
                "sub_type": "normal",
                "message_id": 106,
                "group_id": 800001,
                "user_id": 999000,
                "sender": {"user_id": 999000, "nickname": "Admin", "role": "owner"},
                "message": [
                    {"type": "reply", "data": {"id": "70001"}},
                    {"type": "text", "data": {"text": "/投稿 #沙雕 #E2E 绝世好活"}},
                ],
            }
        )
        assert len(hub_state["uploads"]) == 1
        assert len(hub_state["submissions"]) == 1
        assert hub_state["submissions"][0]["tags"] == ["沙雕", "E2E"]
        assert hub_state["submissions"][0]["title"] == "绝世好活"
        assert hub_state["submissions"][0]["blocks"] == [
            {"type": "text", "text": "被引用的绝世好活正文"},
            {"type": "image", "media_id": "e2e-m-1"},
        ]

        # 13. 验证 `astrbot_compat.reload_plugin` 宿主热重载与 `terminate()`
        assert astrbot_compat.can_reload_plugin(real_ctx) is True
        reload_ok = await astrbot_compat.reload_plugin(
            real_ctx, "astrbot_sowing_discord"
        )
        assert reload_ok is True
        reloaded_meta = real_ctx.get_registered_star("astrbot_sowing_discord")
        assert reloaded_meta is not None and reloaded_meta.star_cls is not None
        await reloaded_meta.star_cls.terminate()
    finally:
        for smd in list(star_registry):
            if getattr(smd, "star_cls", None) is not None and hasattr(
                smd.star_cls, "terminate"
            ):
                try:
                    await smd.star_cls.terminate()
                except Exception:
                    pass
        star_map.clear()
        star_map.update(saved_star_map)
        star_registry.clear()
        star_registry.extend(saved_star_reg)
        star_handlers_registry.clear()
        for h in saved_handlers:
            star_handlers_registry.append(h)
        for mod_key in list(sys.modules):
            if mod_key in ("data", "data.plugins") or mod_key.startswith(
                "data.plugins.astrbot_sowing_discord"
            ):
                sys.modules.pop(mod_key, None)
        await onebot_adapter.terminate()
        if hasattr(astr_db, "engine"):
            await astr_db.engine.dispose()
        await runner.cleanup()


@pytest.mark.skipif(
    not ASTRBOT_AVAILABLE,
    reason="真实 AstrBot QQ 官方机器人端到端测试仅在安装 AstrBot 的环境中执行",
)
@pytest.mark.asyncio
async def test_real_qq_official_adapter_end_to_end_pipeline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """真实 `QQOfficialPlatformAdapter` + `QQOfficialMessageEvent` + 9 阶段 `PipelineScheduler` 全链路测试。"""
    import base64

    pytest.importorskip("botpy")
    from botpy.types.message import Media

    from astrbot.api.platform import MessageType
    from astrbot.core.astrbot_config_mgr import AstrBotConfigManager
    from astrbot.core.config.astrbot_config import AstrBotConfig as RealAstrBotConfig
    from astrbot.core.conversation_mgr import ConversationManager
    from astrbot.core.db.sqlite import SQLiteDatabase
    from astrbot.core.persona_mgr import PersonaManager
    from astrbot.core.pipeline.context import PipelineContext
    from astrbot.core.pipeline.scheduler import PipelineScheduler
    from astrbot.core.platform.sources.qqofficial.qqofficial_message_event import (
        QQOfficialMessageEvent,
    )
    from astrbot.core.platform.sources.qqofficial.qqofficial_platform_adapter import (
        PatchedGroupMessage,
        QQOfficialPlatformAdapter,
    )
    from astrbot.core.platform_message_history_mgr import PlatformMessageHistoryManager
    from astrbot.core.provider.entities import (
        LLMResponse,
        ProviderMetaData,
        ProviderType,
    )
    from astrbot.core.provider.provider import Provider
    from astrbot.core.star.context import Context as RealContext
    from astrbot.core.star.star import star_map, star_registry
    from astrbot.core.star.star_handler import star_handlers_registry
    from astrbot.core.star.star_manager import PluginManager
    from astrbot.core.umop_config_router import UmopConfigRouter
    from astrbot.core.utils.shared_preferences import SharedPreferences

    # 1. 启动返回 WebP 聊天记录切片图的本地测试 Hub
    webp_buf = io.BytesIO()
    PILImage.new("RGB", (16, 16), color=(60, 140, 210)).save(webp_buf, format="WEBP")
    webp_bytes = webp_buf.getvalue()

    hub_state: dict[str, Any] = {"uploads": [], "submissions": [], "origin": ""}
    app = web.Application()

    async def h_meta(_r: web.Request) -> web.Response:
        return web.json_response(
            {
                "hub_id": "official-main",
                "schema_version": "1.0",
                "capabilities": {"video_file": False, "feedback": True},
                "limits": {"max_image_bytes": 10_485_760},
            }
        )

    async def h_chal(_r: web.Request) -> web.Response:
        return web.json_response(
            {"challenge_id": "qq-c", "nonce_prefix": "qq-p", "difficulty_bits": 4}
        )

    async def h_reg(_r: web.Request) -> web.Response:
        return web.json_response({"instance_id": "qq-i", "instance_token": "qq-tok"})

    async def h_feed(_r: web.Request) -> web.Response:
        orig = hub_state["origin"]
        return web.json_response(
            {
                "items": [
                    {
                        "schema_version": "1.0",
                        "id": "01JQQOFFCHAT",
                        "seq": 1,
                        "hub_id": "official-main",
                        "title": "官方Bot聊天切片",
                        "summary": "WebP切片自动转码JPG投递",
                        "tags": ["聊天记录"],
                        "nsfw_level": 0,
                        "score": 95.0,
                        "blocks": [
                            {
                                "type": "chat_record",
                                "rendered_images": [
                                    {
                                        "url": f"{orig}/media/chat_slice.webp",
                                        "mime": "image/webp",
                                    }
                                ],
                                "messages": [
                                    {
                                        "sender_alias": "群友A",
                                        "content": [{"type": "text", "text": "官方Bot好活"}],
                                    }
                                ],
                            }
                        ],
                    },
                    {
                        "schema_version": "1.0",
                        "id": "01JQQOFFAMBIENT",
                        "seq": 2,
                        "hub_id": "official-main",
                        "title": "读空气主动推送好活",
                        "summary": "冷场破冰测试",
                        "tags": ["沙雕"],
                        "nsfw_level": 0,
                        "score": 90.0,
                        "blocks": [
                            {
                                "type": "image",
                                "url": f"{orig}/media/chat_slice.webp",
                                "mime": "image/webp",
                            }
                        ],
                    },
                ],
                "tombstones": [],
                "next_seq": 3,
                "has_more": False,
            }
        )

    async def h_upload(req: web.Request) -> web.Response:
        reader = await req.multipart()
        fld = await reader.next()
        assert fld is not None
        hub_state["uploads"].append(await fld.read())
        return web.json_response(
            {"media_id": f"qq-m-{len(hub_state['uploads'])}", "duplicate": False}
        )

    async def h_sub(req: web.Request) -> web.Response:
        hub_state["submissions"].append(await req.json())
        return web.json_response({"submission_id": "qq-sub-1", "status": "pending"})

    async def h_media(_r: web.Request) -> web.Response:
        return web.Response(body=webp_bytes, content_type="image/webp")

    app.router.add_get("/api/v1/meta", h_meta)
    app.router.add_get("/api/v1/instances/challenge", h_chal)
    app.router.add_post("/api/v1/instances/register", h_reg)
    app.router.add_get("/api/v1/feed", h_feed)
    app.router.add_post("/api/v1/submissions/media", h_upload)
    app.router.add_post("/api/v1/submissions", h_sub)
    app.router.add_get("/media/{name}", h_media)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
    origin = f"http://127.0.0.1:{port}"
    hub_state["origin"] = origin

    # 2. 构建隔离 AstrBot 运行时并配置真实 QQOfficialPlatformAdapter（自定义 id='qq_off_main'）
    group_openid = "A1B2C3D4E5F60718293A4B5C6D7E8F90"
    admin_openid = "F0E1D2C3B4A5968778695A4B3C2D1E0F"

    astrbot_root = tmp_path / "astrbot_qq_off_rt"
    (astrbot_root / "data" / "plugins").mkdir(parents=True, exist_ok=True)
    (astrbot_root / "data" / "config").mkdir(parents=True, exist_ok=True)
    (astrbot_root / "data" / "temp").mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("ASTRBOT_ROOT", str(astrbot_root))
    monkeypatch.syspath_prepend(str(astrbot_root))

    plugin_src_root = Path(__file__).resolve().parent.parent
    shutil.copytree(
        plugin_src_root,
        astrbot_root / "data" / "plugins" / "astrbot_sowing_discord",
        ignore=shutil.ignore_patterns(
            ".git", ".venv", "__pycache__", ".pytest_cache", "tests"
        ),
    )
    # target_groups 直接填写裸 32 位十六进制 group_openid！
    (astrbot_root / "data" / "config" / "astrbot_sowing_discord_config.json").write_text(
        json.dumps(
            {
                "official_hub_enabled": True,
                "official_hub_url": origin,
                "target_groups": [group_openid],
                "llm_comment_prob": 1.0,
                "qq_native_forward": True,
                "quiet_hours": "00:00-00:00",
            },
            ensure_ascii=False,
        ),
        encoding="utf-8-sig",
    )

    event_queue: asyncio.Queue[Any] = asyncio.Queue()
    core_cfg = RealAstrBotConfig(
        config_path=str(astrbot_root / "data" / "cmd_config.json")
    )
    core_cfg["admins_id"] = [admin_openid]
    core_cfg["wake_prefix"] = ["/"]
    core_cfg["provider_settings"]["enable"] = False

    astr_db = SQLiteDatabase(str(astrbot_root / "data" / "astrbot_qq_e2e.db"))
    await astr_db.initialize()
    local_sp = SharedPreferences(db_helper=astr_db)
    await local_sp.initialize()
    import astrbot.core as core_mod
    import astrbot.core.star.star_manager as sm_mod

    monkeypatch.setattr(sm_mod, "sp", local_sp)
    if hasattr(core_mod, "sp"):
        monkeypatch.setattr(core_mod, "sp", local_sp, raising=False)

    ucr = UmopConfigRouter(sp=local_sp)
    await ucr.initialize()
    cfg_mgr = AstrBotConfigManager(default_config=core_cfg, ucr=ucr, sp=local_sp)
    await cfg_mgr.initialize()
    if len(inspect.signature(ConversationManager).parameters) >= 2:
        conv_mgr = ConversationManager(astr_db, cfg_mgr)
    else:
        conv_mgr = ConversationManager(astr_db)  # type: ignore[call-arg]
    hist_mgr = PlatformMessageHistoryManager(astr_db)
    persona_mgr = PersonaManager(astr_db, cfg_mgr)
    await persona_mgr.initialize()

    class _QQOffProvider(Provider):
        def __init__(self) -> None:
            super().__init__(
                provider_config={
                    "id": "qq_off_llm",
                    "type": "openai_chat_completion",
                    "model": "mock-gpt",
                },
                provider_settings={},
            )

        def get_current_key(self) -> str:
            return "sk-mock"

        def set_key(self, key: str) -> None:
            pass

        def get_models(self) -> list[str]:
            return ["mock-gpt"]

        async def text_chat(
            self, prompt: str | None = None, **kwargs: Any
        ) -> LLMResponse:
            return LLMResponse(role="assistant", completion_text="官方Bot锐评：好活当赏")

        def meta(self) -> ProviderMetaData:
            return ProviderMetaData(
                id="qq_off_llm",
                model="mock-gpt",
                type="openai_chat_completion",
                provider_type=ProviderType.CHAT_COMPLETION,
            )

    e2e_prov = _QQOffProvider()

    class _ProvMgr:
        def __init__(self, prov: Provider) -> None:
            from astrbot.core.provider.register import llm_tools

            self.prov = prov
            self.provider_insts = [prov]
            self.tts_provider_insts: list[Any] = []
            self.stt_provider_insts: list[Any] = []
            self.embedding_provider_insts: list[Any] = []
            self.inst_map = {prov.meta().id: prov}
            self.llm_tools = llm_tools

        async def get_provider_by_id(self, pid: str) -> Optional[Provider]:
            return self.inst_map.get(pid)

        def get_using_provider(
            self, provider_type: Any = None, umo: Optional[str] = None, **_kw: Any
        ) -> Optional[Provider]:
            return (
                self.prov
                if provider_type in (None, ProviderType.CHAT_COMPLETION)
                else None
            )

        async def get_using_provider_async(
            self, provider_type: Any = None, umo: Optional[str] = None, **_kw: Any
        ) -> Optional[Provider]:
            return (
                self.prov
                if provider_type in (None, ProviderType.CHAT_COMPLETION)
                else None
            )

    qq_adapter = QQOfficialPlatformAdapter(
        platform_config={
            "id": "qq_off_main",
            "type": "qq_official",
            "enable": True,
            "appid": "102030405",
            "secret": "mock-secret",
            "enable_group_c2c": True,
            "enable_guild_direct_message": False,
        },
        platform_settings={},
        event_queue=event_queue,
    )

    uploaded_images: list[bytes] = []
    group_api_posts: list[dict[str, Any]] = []

    async def _mock_upload_image(
        _self: Any, image_base64: str, file_type: int, **kwargs: Any
    ) -> Media:
        raw_img = base64.b64decode(image_base64)
        uploaded_images.append(raw_img)
        return Media(
            file_uuid=f"uuid-{len(uploaded_images)}",
            file_info=f"info-{len(uploaded_images)}",
            ttl=3600,
        )

    async def _mock_post_group_message(**kwargs: Any) -> dict[str, Any]:
        group_api_posts.append(kwargs)
        return {"id": f"ROBOT1.0_SENT_{len(group_api_posts)}"}

    monkeypatch.setattr(
        QQOfficialMessageEvent, "upload_group_and_c2c_image", _mock_upload_image
    )
    monkeypatch.setattr(
        qq_adapter.client.api, "post_group_message", _mock_post_group_message
    )

    from astrbot.core.utils import media_utils

    if hasattr(media_utils, "MediaResolver"):
        _orig_to_path = media_utils.MediaResolver.to_path

        async def _patched_to_path(self: Any, *a: Any, **kw: Any) -> str:
            if str(getattr(self, "source", "")).startswith(origin):
                temp_img = astrbot_root / "data" / "temp" / "qq_off_quoted.webp"
                temp_img.parent.mkdir(parents=True, exist_ok=True)
                temp_img.write_bytes(webp_bytes)
                return str(temp_img.resolve())
            return await _orig_to_path(self, *a, **kw)

        monkeypatch.setattr(media_utils.MediaResolver, "to_path", _patched_to_path)

    class _FakePlatformMgr:
        platform_insts = [qq_adapter]

        def get_insts(self) -> list[Any]:
            return self.platform_insts

    real_ctx = RealContext(
        event_queue=event_queue,
        config=core_cfg,
        db=astr_db,
        provider_manager=_ProvMgr(e2e_prov),  # type: ignore[arg-type]
        platform_manager=_FakePlatformMgr(),
        conversation_manager=conv_mgr,
        message_history_manager=hist_mgr,
        persona_manager=persona_mgr,
        astrbot_config_mgr=cfg_mgr,
        knowledge_base_manager=None,  # type: ignore[arg-type]
        cron_manager=None,  # type: ignore[arg-type]
    )

    saved_star_map = dict(star_map)
    saved_star_reg = list(star_registry)
    saved_handlers = list(star_handlers_registry)
    star_map.clear()
    star_registry.clear()
    star_handlers_registry.clear()

    pm = PluginManager(context=real_ctx, config=core_cfg)
    pm.plugin_store_path = str(astrbot_root / "data" / "plugins")
    pm.plugin_config_path = str(astrbot_root / "data" / "config")

    pipe_kwargs: dict[str, Any] = {
        "astrbot_config": core_cfg,
        "plugin_manager": pm,
        "astrbot_config_id": "default",
        "db_helper": astr_db,
    }
    if "agent_runtimes" in inspect.signature(PipelineContext).parameters:
        pipe_kwargs["agent_runtimes"] = {"astrbot": object()}
    scheduler = PipelineScheduler(PipelineContext(**pipe_kwargs))
    await scheduler.initialize()

    async def _dispatch_qq_official_group_msg(payload_d: dict[str, Any]) -> Any:
        qq_msg = PatchedGroupMessage(qq_adapter.client.api, "evt-1", payload_d)
        parse = QQOfficialPlatformAdapter._parse_from_qqofficial
        # 4.30.0 根据消息中的 mentions 自动识别，较新版本支持显式指定。
        options = {"force_group_mention": True} if "force_group_mention" in inspect.signature(parse).parameters else {}
        abm = await parse(qq_msg, MessageType.GROUP_MESSAGE, bot=None, **options)
        abm.group_id = qq_msg.group_openid
        abm.session_id = abm.group_id
        qq_adapter.remember_session_scene(abm.session_id, "group")
        qq_adapter.remember_session_message_id(abm.session_id, abm.message_id)
        astr_ev = qq_adapter.create_event(abm)
        await scheduler.execute(astr_ev)
        return astr_ev

    try:
        ok, err = await pm.load(specified_dir_name="astrbot_sowing_discord")
        assert ok is True, f"PluginManager.load failed: {err}"
        loaded_meta = real_ctx.get_registered_star("astrbot_sowing_discord")
        assert loaded_meta is not None and loaded_meta.star_cls is not None
        live_plugin = loaded_meta.star_cls
        await live_plugin.sync_all_sources()

        # 1. `@Bot /来坨史 聊天记录` -> 复用触发消息 passive `msg_id` + WebP 自动转码为真实 JPEG 上传！
        await _dispatch_qq_official_group_msg(
            {
                "id": "ROBOT1.0_TRIGGER_PULL",
                "group_openid": group_openid,
                "content": '<qqbot-at-user id="BOT_SELF" /> /来坨史 聊天记录',
                "timestamp": "2026-12-13T13:50:00+08:00",
                "author": {
                    "id": admin_openid,
                    "member_openid": admin_openid,
                    "member_nickname": "AdminUser",
                },
                "mentions": [{"id": "BOT_SELF", "username": "Bot", "is_you": True}],
                "attachments": [],
            }
        )
        assert len(uploaded_images) == 1
        # WebP 切片已被 MediaCache 转码为标准 JPEG（FF D8 FF 魔数）上传至 QQ 官方接口！
        assert uploaded_images[0][:3] == b"\xff\xd8\xff"
        assert len(group_api_posts) == 1
        assert group_api_posts[0]["group_openid"] == group_openid
        assert group_api_posts[0]["msg_id"] == "ROBOT1.0_TRIGGER_PULL"
        assert group_api_posts[0]["msg_type"] == 7
        assert "官方Bot锐评" in (group_api_posts[0].get("content") or "")

        # 2. `@Bot /史库 状态` -> 域名圆点自动脱敏为 `banshi(.)ankaanka(.)org`，避免未备案链接拦截
        await _dispatch_qq_official_group_msg(
            {
                "id": "ROBOT1.0_TRIGGER_STATUS",
                "group_openid": group_openid,
                "content": '<qqbot-at-user id="BOT_SELF" /> /史库 状态',
                "timestamp": "2026-12-13T13:50:10+08:00",
                "author": {
                    "id": "NORMAL_MEMBER_OPENID",
                    "member_openid": "NORMAL_MEMBER_OPENID",
                    "member_nickname": "MemberUser",
                },
                "mentions": [{"id": "BOT_SELF", "username": "Bot", "is_you": True}],
                "attachments": [],
            }
        )
        status_payload = group_api_posts[-1]
        status_body = status_payload.get("content") or str(
            status_payload.get("markdown") or ""
        )
        assert "banshi(.)ankaanka(.)org" in status_body
        assert "https://" not in status_body

        # 3. 引用图文 `@Bot /投稿 #官方Bot 群友神回复`（QQ 官方 message_type=103 引用载荷）
        await _dispatch_qq_official_group_msg(
            {
                "id": "ROBOT1.0_TRIGGER_SUBMIT",
                "group_openid": group_openid,
                "message_type": 103,
                "msg_elements": [
                    {
                        "id": "QUOTED_QQ_MSG_1",
                        "content": "QQ官方群里的逆天好活",
                        "attachments": [
                            {
                                "content_type": "image/webp",
                                "url": f"{origin}/media/chat_slice.webp",
                                "filename": "chat_slice.webp",
                            }
                        ],
                    }
                ],
                "content": '<qqbot-at-user id="BOT_SELF" /> /投稿 #官方Bot 群友神回复',
                "timestamp": "2026-12-13T13:50:20+08:00",
                "author": {
                    "id": admin_openid,
                    "member_openid": admin_openid,
                    "member_nickname": "AdminUser",
                },
                "mentions": [{"id": "BOT_SELF", "username": "Bot", "is_you": True}],
                "attachments": [],
            }
        )
        assert len(hub_state["uploads"]) == 1
        assert len(hub_state["submissions"]) == 1
        assert hub_state["submissions"][0]["tags"] == ["官方Bot"]
        assert hub_state["submissions"][0]["title"] == "群友神回复"

        # 4. 读空气主动破冰：配置中的裸 32 位十六进制 `group_openid` 自动路由至 `qq_off_main:GroupMessage:<openid>`
        expected_umo = f"qq_off_main:GroupMessage:{group_openid}"
        live_plugin.db.upsert_group_settings(
            expected_umo,
            defaults=live_plugin.default_group_settings,
            cooldown_sec=0,
        )
        twenty_min_ago = (datetime.now() - timedelta(minutes=20)).timestamp()
        live_plugin.air_reader._groups.clear()
        live_plugin.air_reader.record_human_message(expected_umo, now_ts=twenty_min_ago)
        ambient_delivered = await live_plugin.run_ambient_tick()
        assert ambient_delivered == [expected_umo]
        # 主动推送无 msg_id，不占用被动回复上下文且无原生 Markdown 报错
        assert "msg_id" not in group_api_posts[-1]
        assert group_api_posts[-1]["msg_type"] == 7

        await live_plugin.terminate()
    finally:
        for smd in list(star_registry):
            if getattr(smd, "star_cls", None) is not None and hasattr(
                smd.star_cls, "terminate"
            ):
                try:
                    await smd.star_cls.terminate()
                except Exception:
                    pass
        star_map.clear()
        star_map.update(saved_star_map)
        star_registry.clear()
        star_registry.extend(saved_star_reg)
        star_handlers_registry.clear()
        for h in saved_handlers:
            star_handlers_registry.append(h)
        for mod_key in list(sys.modules):
            if mod_key in ("data", "data.plugins") or mod_key.startswith(
                "data.plugins.astrbot_sowing_discord"
            ):
                sys.modules.pop(mod_key, None)
        if hasattr(astr_db, "engine"):
            await astr_db.engine.dispose()
        await runner.cleanup()
