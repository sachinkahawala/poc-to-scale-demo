"""The POC variant's review wait: keep the process alive and serve a throwaway
/review endpoint until the token is resolved. Framework-agnostic - both POC
runners use it, and `demo approve` falls back to this port when no scheduler
is running."""

from __future__ import annotations

import asyncio

from common.state import StateStore

POC_REVIEW_PORT = 8401


async def wait_for_review(state: StateStore, token: str) -> dict:
    import uvicorn
    from starlette.applications import Starlette
    from starlette.requests import Request
    from starlette.responses import JSONResponse
    from starlette.routing import Route

    resolved: asyncio.Future[dict] = asyncio.get_running_loop().create_future()

    async def post_review(request: Request) -> JSONResponse:
        body = await request.json()
        if body.get("token") != token:
            return JSONResponse({"error": "unknown token"}, status_code=404)
        resolution = {
            "approved": bool(body.get("approved", True)),
            "reviewer": body.get("reviewer", "api"),
            "note": body.get("note", ""),
        }
        await state.wake_review(token, resolution["approved"],
                                resolution["reviewer"], resolution["note"])
        if not resolved.done():
            resolved.set_result(resolution)
        return JSONResponse({"ok": True})

    app = Starlette(routes=[Route("/review", post_review, methods=["POST"])])
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=POC_REVIEW_PORT, log_level="error")
    )
    serve_task = asyncio.create_task(server.serve())
    try:
        return await resolved
    finally:
        server.should_exit = True
        await serve_task
