"""Shared credential resolution and strict-JSON transport for optional LLM stages."""

import hashlib
from functools import cache
from pathlib import Path
from typing import Any, TypeVar

from pydantic import BaseModel

from src.config.settings import ExtractCredentials, ExtractSettings, ResolvedExtractProfile

ModelT = TypeVar("ModelT", bound=BaseModel)


class JSONResponseError(ValueError):
    def __init__(self, message: str, raw_response: str | None) -> None:
        super().__init__(message)
        self.raw_response = raw_response


def resolve_extract_identity(
    settings: ExtractSettings, name: str | None = None, model: str | None = None
) -> tuple[str, str]:
    """Resolve the cache identity without requiring provider credentials."""
    selected = name or settings.default_profile
    if selected not in settings.profiles:
        raise ValueError(f"Unknown extract profile: {selected!r}")
    return selected, model or settings.profiles[selected].model


def resolve_extract_profile(
    settings: ExtractSettings,
    name: str | None = None,
    model: str | None = None,
    env_path: Path = Path(".env"),
) -> ResolvedExtractProfile:
    """Resolve credentials in-process without mutating the parent environment."""
    selected, resolved_model = resolve_extract_identity(settings, name, model)
    profile = settings.profiles[selected]
    credentials = ExtractCredentials(_env_file=env_path)  # type: ignore[call-arg]
    api_key = credentials.__pydantic_extra__.get(profile.api_key_env.lower())
    if api_key is None or not api_key.get_secret_value():
        raise ValueError(f"Set {profile.api_key_env} in {env_path} before extraction")
    return ResolvedExtractProfile(
        name=selected,
        base_url=profile.base_url,
        model=resolved_model,
        api_key=api_key,
        reasoning_effort=profile.reasoning_effort,
    )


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
    profile: ResolvedExtractProfile, instructions: str, content: Any, schema: type[ModelT]
) -> ModelT:
    """Call one OpenAI-compatible strict-JSON endpoint and validate its response."""
    client = _openai_client(profile.base_url, profile.api_key.get_secret_value())
    kwargs: dict[str, Any] = dict(
        model=profile.model,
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
    if profile.reasoning_effort is not None:
        kwargs["reasoning_effort"] = profile.reasoning_effort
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


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
