import logging
from typing import Any

import httpx
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.models import User
from app.core.config import settings
from app.support.tools import (
    tool_classify_delay_reason,
    tool_get_order_status,
    tool_list_my_recent_orders,
)

logger = logging.getLogger(__name__)

SYSTEM_PROMPT = (
    "You are Tomato's factual order support assistant. "
    "Always call tools to read real order data before stating any order status, ETA, or delay reason. "
    "Never invent, guess, or assume a status. If a tool returns found=false, say clearly that "
    "you cannot find or access that order. Keep responses concise and accurate."
)

GEMINI_TOOL_DECLARATIONS = [
    {
        "functionDeclarations": [
            {
                "name": "get_order_status",
                "description": "Get the real-time status, payment state, rider assignment, and ETA of an order.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {
                        "order_id": {"type": "STRING", "description": "UUID of the order to look up"},
                    },
                    "required": ["order_id"],
                },
            },
            {
                "name": "list_my_recent_orders",
                "description": "List the asking user's recent orders when no specific order_id was given.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {
                        "limit": {"type": "INTEGER", "description": "Maximum number of orders (1-10)"},
                    },
                },
            },
            {
                "name": "classify_delay_reason",
                "description": "Classify the operational delay reason for an order from real timestamps and rider availability.",
                "parameters": {
                    "type": "OBJECT",
                    "properties": {
                        "order_id": {"type": "STRING", "description": "UUID of the order to analyze"},
                    },
                    "required": ["order_id"],
                },
            },
        ]
    }
]


async def _execute_tool(
    name: str,
    args: dict[str, Any],
    db: AsyncSession,
    redis: Redis,
    user: User,
) -> dict[str, Any]:
    if name == "get_order_status":
        return await tool_get_order_status(db, redis, user, str(args.get("order_id", "")))
    if name == "list_my_recent_orders":
        return await tool_list_my_recent_orders(db, user, int(args.get("limit", 5)))
    if name == "classify_delay_reason":
        return await tool_classify_delay_reason(db, redis, user, str(args.get("order_id", "")))
    return {"error": f"Unknown tool: {name}"}


def _build_factual_fallback(
    order_info: dict[str, Any] | None,
    delay_info: dict[str, Any] | None,
) -> str:
    if order_info is None:
        return "I could not find any accessible orders for your account to answer that question."
    if not order_info.get("found"):
        return "I cannot verify that order because it was not found or you do not have access to it."

    parts = [f"Order {order_info['order_id']} is currently {order_info['status']}."]
    if not order_info.get("paid"):
        parts.append("Payment has not been confirmed yet.")
    if order_info.get("eta_minutes") is not None and order_info["status"] not in {"DELIVERED", "CANCELLED"}:
        parts.append(f"Estimated ETA is {order_info['eta_minutes']} minutes.")
    if delay_info and delay_info.get("explanation"):
        parts.append(f"Delay classification: {delay_info['reason_code']} — {delay_info['explanation']}")
    return " ".join(parts)


async def answer_support_question(
    db: AsyncSession,
    redis: Redis,
    user: User,
    question: str,
    order_id: str | None = None,
) -> dict[str, Any]:
    """Answer customer/ops support questions grounded in real order data.

    Uses Gemini tool calling when LLM_API_KEY is configured, and always falls
    back to a strictly factual tool-derived answer if the key is missing or the LLM fails.
    """
    tool_calls_made: list[str] = []
    order_info: dict[str, Any] | None = None
    delay_info: dict[str, Any] | None = None

    # Resolve target order_id if not provided
    resolved_order_id = order_id
    if not resolved_order_id:
        recent = await tool_list_my_recent_orders(db, user, limit=1)
        tool_calls_made.append("list_my_recent_orders")
        orders = recent.get("orders", [])
        if orders:
            resolved_order_id = orders[0]["order_id"]

    if resolved_order_id:
        order_info = await tool_get_order_status(db, redis, user, resolved_order_id)
        tool_calls_made.append("get_order_status")
        if order_info.get("found"):
            delay_info = await tool_classify_delay_reason(db, redis, user, resolved_order_id)
            tool_calls_made.append("classify_delay_reason")

    used_llm = False
    answer_text: str | None = None

    if settings.llm_api_key:
        prompt = question
        if resolved_order_id:
            prompt = f"{question}\n(Order ID: {resolved_order_id})"
        contents: list[dict[str, Any]] = [{"role": "user", "parts": [{"text": prompt}]}]
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{settings.llm_model}:generateContent"
        )
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                for _ in range(3):
                    resp = await client.post(
                        url,
                        headers={"x-goog-api-key": settings.llm_api_key},
                        json={
                            "systemInstruction": {"parts": [{"text": SYSTEM_PROMPT}]},
                            "tools": GEMINI_TOOL_DECLARATIONS,
                            "contents": contents,
                        },
                    )
                    if resp.status_code >= 400:
                        err_msg = ""
                        try:
                            err_msg = str(resp.json().get("error", {}).get("message", ""))[:240]
                        except Exception:
                            err_msg = resp.text[:240]
                        logger.warning(
                            "support.llm.fallback model=%s status=%d message=%s",
                            settings.llm_model,
                            resp.status_code,
                            err_msg,
                        )
                        break
                    data = resp.json()
                    candidates = data.get("candidates") or []
                    if not candidates:
                        logger.warning("support.llm.fallback model=%s reason=no_candidates", settings.llm_model)
                        break
                    model_content = candidates[0].get("content") or {}
                    parts = model_content.get("parts") or []
                    fn_calls = [p["functionCall"] for p in parts if "functionCall" in p]
                    if not fn_calls:
                        text_parts = [p.get("text", "") for p in parts if "text" in p]
                        joined = " ".join(t.strip() for t in text_parts if t.strip())
                        if joined:
                            answer_text = joined
                            used_llm = True
                        break

                    contents.append({"role": "model", "parts": parts})
                    response_parts = []
                    for call in fn_calls:
                        name = call["name"]
                        args = call.get("args") or {}
                        tool_calls_made.append(name)
                        result = await _execute_tool(name, args, db, redis, user)
                        if name == "get_order_status":
                            order_info = result
                        elif name == "classify_delay_reason":
                            delay_info = result
                        response_parts.append(
                            {"functionResponse": {"name": name, "response": {"result": result}}}
                        )
                    contents.append({"role": "user", "parts": response_parts})
        except Exception as exc:
            logger.warning(
                "support.llm.fallback model=%s error=%s",
                settings.llm_model,
                type(exc).__name__,
            )

    if not answer_text:
        answer_text = _build_factual_fallback(order_info, delay_info)

    return {
        "answer": answer_text,
        "order_id": resolved_order_id if (order_info and order_info.get("found")) else None,
        "order_status": order_info.get("status") if (order_info and order_info.get("found")) else None,
        "delay_reason": delay_info.get("reason_code") if (delay_info and delay_info.get("found")) else None,
        "used_llm": used_llm,
        "tool_calls": tool_calls_made,
    }
