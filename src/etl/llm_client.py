"""Shared credential resolution and strict-JSON transport for optional LLM stages."""

import hashlib
from functools import cache
from pathlib import Path
from typing import Any, TypeVar

from pydantic import BaseModel

from src.config.settings import ExtractSettings, ResolvedExtractProfile

ModelT = TypeVar("ModelT", bound=BaseModel)


class JSONResponseError(ValueError):
    def __init__(self, message: str, raw_response: str | None) -> None:
        super().__init__(message)
        self.raw_response = raw_response


def _read_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, separator, value = line.removeprefix("export ").partition("=")
        if not separator:
            continue
        value = value.strip()
        if value[:1] in {"'", '"'}:
            quote = value[0]
            end = value.find(quote, 1)
            if end < 0:
                raise ValueError(f"Unterminated quoted value in {path}")
            value = value[1:end]
        else:
            value = value.split("#", 1)[0].rstrip()
        values[key.strip()] = value
    return values


def resolve_extract_profile(
    settings: ExtractSettings,
    name: str | None = None,
    model: str | None = None,
    env_path: Path = Path(".env"),
) -> ResolvedExtractProfile:
    """Resolve credentials in-process without mutating the parent environment."""
    selected = name or settings.default_profile
    if selected not in settings.profiles:
        raise ValueError(f"Unknown extract profile: {selected!r}")
    profile = settings.profiles[selected]
    api_key = _read_env(env_path).get(profile.api_key_env)
    if not api_key:
        raise ValueError(f"Set {profile.api_key_env} in {env_path} before extraction")
    return ResolvedExtractProfile(
        name=selected, base_url=profile.base_url, model=model or profile.model, api_key=api_key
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

    return OpenAI(api_key=api_key, base_url=base_url)


def request_json(
    profile: ResolvedExtractProfile, instructions: str, content: Any, schema: type[ModelT]
) -> ModelT:
    """Call one OpenAI-compatible strict-JSON endpoint and validate its response."""
    from openai import BadRequestError

    client = _openai_client(profile.base_url, profile.api_key)
    kwargs = dict(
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
    try:
        response = client.chat.completions.create(**kwargs, temperature=0)
    except BadRequestError as error:
        if "temperature is controlled by reasoning_effort" not in str(error):
            raise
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
