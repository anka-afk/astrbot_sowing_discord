"""Cross-platform AstrBot sink using unified_msg_origin + MessageChain."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional, Sequence

from astrbot.api import logger

try:
    from ..astrbot_compat import (
        Image,
        MessageChain,
        Plain,
        build_file_image,
        build_url_image,
        call_onebot_action,
        defang_text_urls_for_qq_official,
        detect_platform_type,
        is_qq_official_message_event,
        is_qq_official_platform,
        resolve_onebot_client,
        send_message_compat,
        send_via_qq_official_event,
    )
    from ..models.meme import MemeBlock, MemeItem
    from ..utils.net_safety import is_public_http_url_literal
except ImportError:
    from astrbot_compat import (
        Image,
        MessageChain,
        Plain,
        build_file_image,
        build_url_image,
        call_onebot_action,
        defang_text_urls_for_qq_official,
        detect_platform_type,
        is_qq_official_message_event,
        is_qq_official_platform,
        resolve_onebot_client,
        send_message_compat,
        send_via_qq_official_event,
    )
    from models.meme import MemeBlock, MemeItem
    from utils.net_safety import is_public_http_url_literal

from .media_cache import MediaCache

# Platforms where external URL images are unreliable or WebP needs JPEG fallback
# (includes QQ Official Bot where `/files` only officially accepts PNG/JPG/GIF & Guild channels require local file_image)
_LOCAL_DOWNLOAD_PLATFORMS = (
    "wechat",
    "weixin",
    "gewechat",
    "wechatpad",
    "wecom",
    "wx",
    "qq_official",
)
_WEBP_DEGRADE_PLATFORMS = (
    "wechat",
    "weixin",
    "gewechat",
    "wechatpad",
    "wecom",
    "wx",
    "qq_official",
)


@dataclass
class DeliveryResult:
    ok: bool
    bot_msg_id: str = ""
    used_native_forward: bool = False
    chains_sent: int = 0
    error: Optional[str] = None


SendCallable = Callable[[str, Any], Awaitable[Any]]
ForwardCallable = Callable[[str, list[dict[str, Any]]], Awaitable[Any]]


def detect_platform(group_umo: str, context: Any = None, event: Any = None) -> str:
    """Resolve canonical lowercase adapter type name across AstrBot >= 4.28.2 (`platform_id` / UMO)."""
    return detect_platform_type(group_umo, context=context, event=event)


def extract_group_id(group_umo: str) -> str:
    if ":" in group_umo:
        return group_umo.rsplit(":", 1)[-1].strip()
    return group_umo.strip()


def _extract_msg_id(send_result: Any) -> str:
    if send_result is None or isinstance(send_result, bool):
        return ""
    if isinstance(send_result, int):
        return str(send_result)
    if isinstance(send_result, Mapping):
        mid = (
            send_result.get("message_id")
            or send_result.get("msg_id")
            or send_result.get("id")
            or ""
        )
        if not mid and isinstance(send_result.get("data"), Mapping):
            mid = (
                send_result["data"].get("message_id")
                or send_result["data"].get("msg_id")
                or send_result["data"].get("id")
                or ""
            )
        return str(mid)
    for attr in ("message_id", "msg_id", "id"):
        val = getattr(send_result, attr, None)
        if val and not isinstance(val, bool):
            return str(val)
    return ""


class AstrBotSink:
    """Delivers MemeItem objects across QQ/Telegram/Discord/WeChat/WeCom/Lark via AstrBot."""

    def __init__(
        self,
        context: Any = None,
        *,
        media_cache: Optional[MediaCache] = None,
        qq_native_forward: bool = False,
        send_fn: Optional[SendCallable] = None,
        qq_forward_fn: Optional[ForwardCallable] = None,
        trusted_origins: Sequence[str] = (),
    ):
        self.context = context
        self.media_cache = media_cache
        self.qq_native_forward = qq_native_forward
        self._send_fn = send_fn
        self._qq_forward_fn = qq_forward_fn
        if trusted_origins:
            self.trusted_origins: tuple[str, ...] = tuple(
                str(o).strip() for o in trusted_origins if str(o).strip()
            )
        elif media_cache is not None:
            self.trusted_origins = tuple(getattr(media_cache, "trusted_origins", ()))
        else:
            self.trusted_origins = ()

    def _needs_local_file(self, platform: str) -> bool:
        return any(p in platform for p in _LOCAL_DOWNLOAD_PLATFORMS)

    def _needs_webp_degrade(self, platform: str) -> bool:
        return any(p in platform for p in _WEBP_DEGRADE_PLATFORMS)

    async def _build_image_component(
        self, url: str, platform: str, mime_hint: str = ""
    ) -> Optional[Any]:
        clean_url = (url or "").strip()
        if not is_public_http_url_literal(clean_url, trusted_origins=self.trusted_origins):
            logger.warning("Blocked unsafe image URL in AstrBotSink: %r", url)
            return None
        if self.media_cache is not None and self._needs_local_file(platform):
            try:
                local_path = await self.media_cache.get_or_download(
                    clean_url,
                    mime_hint=mime_hint,
                    convert_webp_to_jpeg=self._needs_webp_degrade(platform),
                )
                return build_file_image(local_path)
            except ValueError as exc:
                logger.warning("Rejected unsafe/oversized media URL %s: %s", clean_url, exc)
                return None
            except Exception as exc:
                logger.warning("Local media cache download failed for %s: %s", clean_url, exc)
        return build_url_image(clean_url)

    def _build_onebot_forward_nodes_from_msgs(
        self, messages: list[Any], depth: int = 0
    ) -> list[dict[str, Any]]:
        nodes: list[dict[str, Any]] = []
        for idx, msg in enumerate(messages):
            segments: list[dict[str, Any]] = []
            for part in msg.content:
                if part.type == "text" and part.text:
                    segments.append({"type": "text", "data": {"text": part.text}})
                elif part.type in ("image", "gif") and part.url:
                    clean_url = str(part.url).strip()
                    if not is_public_http_url_literal(
                        clean_url, trusted_origins=self.trusted_origins
                    ):
                        logger.warning("Blocked unsafe forward image URL: %r", part.url)
                        continue
                    segments.append({"type": "image", "data": {"file": clean_url}})
                elif part.type == "forward_quote" and part.messages and depth < 3:
                    nested_nodes = self._build_onebot_forward_nodes_from_msgs(
                        part.messages, depth=depth + 1
                    )
                    if nested_nodes:
                        segments.extend(nested_nodes)
            if not segments:
                continue
            nodes.append(
                {
                    "type": "node",
                    "data": {
                        "name": msg.sender_alias,
                        "uin": str(10000 + depth * 100 + idx),
                        "content": segments,
                    },
                }
            )
        return nodes

    def _build_onebot_forward_nodes(self, block: MemeBlock) -> list[dict[str, Any]]:
        return self._build_onebot_forward_nodes_from_msgs(block.messages, depth=0)

    async def _try_send_qq_forward(
        self, group_umo: str, block: MemeBlock
    ) -> Optional[str]:
        if not block.messages:
            return None
        nodes = self._build_onebot_forward_nodes(block)
        if not nodes:
            return None
        group_id = extract_group_id(group_umo)

        if self._qq_forward_fn is not None:
            res = await self._qq_forward_fn(group_id, nodes)
            return _extract_msg_id(res) or "forward_sent"

        # Resolve OneBot client across AstrBot v4 (`get_platform_inst`) & v3 (`get_platform`)
        if self.context is not None:
            client = resolve_onebot_client(context=self.context, group_umo=group_umo)
            if client is not None:
                res = await call_onebot_action(
                    client,
                    "send_group_forward_msg",
                    group_id=int(group_id) if group_id.isdigit() else group_id,
                    messages=nodes,
                )
                return _extract_msg_id(res) or "forward_sent"
        return None

    async def build_chains(
        self,
        item: MemeItem,
        group_umo: str,
        *,
        commentary: Optional[str] = None,
        skip_chat_blocks: bool = False,
    ) -> list[MessageChain]:
        """Convert MemeItem blocks into one or more AstrBot MessageChains."""
        platform = detect_platform(group_umo, self.context)
        components: list[Any] = []

        if commentary:
            components.append(Plain(f"{commentary}\n"))
        if item.title and not any(b.type == "video_link" and b.title == item.title for b in item.blocks):
            components.append(Plain(f"【{item.title}】\n"))

        for block in item.blocks:
            if block.type == "text" and block.text:
                components.append(Plain(block.text))
            elif block.type in ("image", "gif") and block.url:
                comp = await self._build_image_component(block.url, platform, block.mime)
                if comp is not None:
                    components.append(comp)
            elif block.type == "chat_record":
                if skip_chat_blocks:
                    continue
                if block.rendered_images:
                    for slice_img in block.rendered_images:
                        if slice_img.url:
                            comp = await self._build_image_component(
                                slice_img.url, platform, slice_img.mime
                            )
                            if comp is not None:
                                components.append(comp)
                elif block.messages:
                    # Fallback plain-text dialogue when rendered_images absent (e.g., local source)
                    lines: list[str] = []
                    for node in block.messages:
                        body = " ".join(
                            p.text for p in node.content if p.type == "text" and p.text
                        )
                        if body:
                            lines.append(f"{node.sender_alias}: {body}")
                    if lines:
                        components.append(Plain("\n".join(lines)))
            elif block.type == "video_link":
                if block.cover_url:
                    comp = await self._build_image_component(block.cover_url, platform, "image/webp")
                    if comp is not None:
                        components.append(comp)
                label = f"[{block.platform}] " if block.platform else ""
                title = block.title or "外链视频"
                components.append(Plain(f"{label}{title}\n{block.url}"))
            elif block.type == "video_file":
                if block.cover_url:
                    comp = await self._build_image_component(block.cover_url, platform, "image/webp")
                    if comp is not None:
                        components.append(comp)
                link = block.play_page_url or block.url
                if is_public_http_url_literal(link, self.trusted_origins):
                    components.append(Plain(f"[视频] {link}"))

        if not components:
            return []
        chain = MessageChain(chain=components)
        if is_qq_official_platform(platform):
            chain.use_markdown_ = False
        return [chain]

    @staticmethod
    def _defang_chain_urls_if_needed(chain: MessageChain) -> Optional[MessageChain]:
        changed = False
        new_components: list[Any] = []
        for comp in getattr(chain, "chain", None) or ():
            if isinstance(comp, Plain):
                raw_text = getattr(comp, "text", "") or ""
                defanged = defang_text_urls_for_qq_official(raw_text)
                if defanged != raw_text:
                    changed = True
                    new_components.append(Plain(defanged))
                    continue
            new_components.append(comp)
        if not changed:
            return None
        fallback_chain = MessageChain(chain=new_components)
        fallback_chain.use_markdown_ = False
        return fallback_chain

    async def _send_chain_once(
        self,
        group_umo: str,
        chain: MessageChain,
        *,
        platform: str = "",
        event: Any = None,
    ) -> Any:
        if self._send_fn is not None:
            return await self._send_fn(group_umo, chain)
        if is_qq_official_platform(platform) and is_qq_official_message_event(event):
            await send_via_qq_official_event(event, chain)
            return None
        if self.context is not None:
            return await send_message_compat(self.context, group_umo, chain)
        raise RuntimeError("No AstrBot context or send_fn configured for AstrBotSink")

    async def _send_chain(
        self,
        group_umo: str,
        chain: MessageChain,
        *,
        platform: str = "",
        event: Any = None,
    ) -> Any:
        try:
            return await self._send_chain_once(
                group_umo, chain, platform=platform, event=event
            )
        except Exception as exc:
            if is_qq_official_platform(platform):
                defanged_chain = self._defang_chain_urls_if_needed(chain)
                if defanged_chain is not None:
                    logger.info(
                        "QQ Official rejected message with raw URL (%s); retrying with defanged URL",
                        exc,
                    )
                    return await self._send_chain_once(
                        group_umo, defanged_chain, platform=platform, event=event
                    )
            raise

    async def deliver(
        self,
        item: MemeItem,
        group_umo: str,
        *,
        commentary: Optional[str] = None,
        event: Any = None,
    ) -> DeliveryResult:
        """Deliver MemeItem to group_umo across OneBot, QQ Official, WeChat, Telegram, Discord, etc."""
        platform = detect_platform(group_umo, self.context, event=event)
        used_native_forward = False
        first_msg_id = ""
        chains_sent = 0

        chat_blocks = [b for b in item.blocks if b.type == "chat_record"]
        skip_chat_in_chain = False

        if self.qq_native_forward and platform == "aiocqhttp" and chat_blocks:
            all_forwarded = True
            for cb in chat_blocks:
                try:
                    fwd_id = await self._try_send_qq_forward(group_umo, cb)
                    if not fwd_id:
                        all_forwarded = False
                        break
                    if not first_msg_id:
                        first_msg_id = fwd_id
                except Exception as exc:
                    logger.warning(
                        "QQ native forward failed for %s (%s); falling back to rendered_images",
                        item.uid,
                        exc,
                    )
                    all_forwarded = False
                    break
            if all_forwarded:
                used_native_forward = True
                skip_chat_in_chain = True
                chains_sent += len(chat_blocks)

        chains = await self.build_chains(
            item,
            group_umo,
            commentary=commentary,
            skip_chat_blocks=skip_chat_in_chain,
        )

        try:
            for chain in chains:
                res = await self._send_chain(
                    group_umo, chain, platform=platform, event=event
                )
                chains_sent += 1
                if not first_msg_id:
                    first_msg_id = _extract_msg_id(res)
            if chains_sent == 0:
                return DeliveryResult(ok=False, error="empty_meme_content")
            return DeliveryResult(
                ok=True,
                bot_msg_id=first_msg_id,
                used_native_forward=used_native_forward,
                chains_sent=chains_sent,
            )
        except Exception as exc:
            logger.warning("Delivery failed for %s -> %s: %s", item.uid, group_umo, exc)
            return DeliveryResult(
                ok=False,
                bot_msg_id=first_msg_id,
                used_native_forward=used_native_forward,
                chains_sent=chains_sent,
                error=str(exc),
            )
