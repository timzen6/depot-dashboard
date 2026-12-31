"""Shared strict-JSON transport and request fan-out for optional LLM stages."""

import hashlib
from collections.abc import Iterable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from functools import cache
from pathlib import Path
from typing import Any, TypeVar

from pydantic import BaseModel

from src.config.settings import ExtractSettings

ModelT = TypeVar("ModelT", bound=BaseModel)
KeyT = TypeVar("KeyT")


class JSONResponseError(ValueError):
    def __init__(self, message: str, raw_response: str | None) -> None:
        super().__init__(message)
        self.raw_response = raw_response


def _wire_schema(value: Any) -> Any:
    unsupported = {"format", "minimum", "maximum", "exclusiveMinimum", "minLength", "maxLength"}
    if isinstance(value, dict):
        return {key: _wire_schema(item) for key, item in value.items() if key not in unsupported}
    if isinstance(value, list):
        return [_wire_schema(item) for item in value]
    return value


@cache
def _openai_client(base_url: str, api_key: str) -> Any:
    from openai import OpenAI

    return OpenAI(api_key=api_key, base_url=base_url, timeout=120.0, max_retries=1)


def request_json(
    settings: ExtractSettings, instructions: str, content: Any, schema: type[ModelT]
) -> ModelT:
    """Call one OpenAI-compatible strict-JSON endpoint and validate its response."""
    client = _openai_client(settings.base_url, settings.require_api_key())
    kwargs: dict[str, Any] = dict(
        model=settings.model,
        messages=[
            {"role": "system", "content": instructions},
            {"role": "user", "content": content},
        ],
        response_format={
            "type": "json_schema",
            "json_schema": {
                "name": schema.__name__,
                "strict": True,
                "schema": _wire_schema(schema.model_json_schema()),
            },
        },
    )
    if settings.reasoning_effort is not None:
        kwargs["reasoning_effort"] = settings.reasoning_effort
    response = client.chat.completions.create(**kwargs)
    raw = response.choices[0].message.content
    if isinstance(raw, list):
        raw = "".join(
            str(part.get("text", ""))
            for part in raw
            if isinstance(part, dict) and part.get("type") == "text"
        )
    try:
        if raw is None:
            raise ValueError("Empty LLM response")
        return schema.model_validate_json(raw)
    except ValueError as error:
        raise JSONResponseError(str(error), raw) from error


def run_parallel_requests(
    settings: ExtractSettings,
    instructions: str,
    schema: type[ModelT],
    payloads: Iterable[tuple[KeyT, Any]],
    workers: int,
) -> Iterator[tuple[KeyT, Future[ModelT]]]:
    """Fan out requests while payload preparation and result handling stay on the caller's thread.

    Payloads are pulled only as workers free up, so rendered pages do not pile up in memory.
    """
    pool = ThreadPoolExecutor(max_workers=workers)
    running: dict[Future[ModelT], KeyT] = {}
    try:
        for key, content in payloads:
            running[pool.submit(request_json, settings, instructions, content, schema)] = key
            if len(running) >= workers:
                future = next(as_completed(running))
                yield running.pop(future), future
        for future in as_completed(running):
            yield running[future], future
    finally:
        # Never block an interrupt on in-flight requests; queued ones are dropped.
        pool.shutdown(wait=False, cancel_futures=True)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
