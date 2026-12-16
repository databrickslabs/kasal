"""
ImageGenerationTool — text to image over an OpenAI-compatible images endpoint.

Replaces the old DallETool, which hardcoded ``dall-e-3`` and that model's
parameter vocabulary (``quality: standard|hd``, ``256x256``). Three things
changed:

- **The model is configuration, not a constant.** Default is ``gpt-image-1``;
  set ``model`` in the tool config to use anything else the endpoint serves.
- **The endpoint is configuration too.** Set ``base_url`` in the teamspace
  tool config (Configuration → Tools; it replaced the OPENAI_BASE_URL env var).
  Any OpenAI-compatible image endpoint on a public (globally routable) address
  works without touching this file; private addresses are refused (see
  ``src/docs/TOOLS.md``).
- **Both response shapes are handled.** Current image models return
  ``b64_json``; the older ones returned a short-lived ``url``. The old tool read
  ``url`` only, so it would have returned "Failed to generate image" against any
  current model.

The API key is passed in explicitly (``api_key``): Kasal's ToolFactory reads it
from the workspace's ApiKeysService, an exported app from its own environment.
It is never read from ``os.environ`` here, because Kasal serves many workspaces
from one process and the environment is shared by all of them.
"""

import json
import logging
from typing import Any, Literal

from pydantic import BaseModel, Field

from .base import BaseTool, EnvVar
from .web_fetch import _http_json

logger = logging.getLogger(__name__)

#: How much of a base64 payload to hand back to the agent. A 1024x1024 PNG is
#: ~1-2 MB base64 — pasting that into the conversation blows the context window
#: and costs a fortune in tokens for something the model cannot read anyway.
_B64_PREVIEW_CHARS = 256


class ImagePromptSchema(BaseModel):
    """Input for the image generation tool."""

    image_description: str = Field(
        description="What the image should show. Be specific: subject, style, "
        "composition, colours, mood."
    )


class ImageGenerationTool(BaseTool):
    name: str = "Image Generation Tool"
    description: str = (
        "Generates an image from a text description. Returns the image as a "
        "base64 payload or a URL, depending on the model. Use for illustrations, "
        "concept art, diagrams and visual mockups."
    )
    args_schema: type[BaseModel] = ImagePromptSchema

    #: Any model the configured endpoint serves. gpt-image-1 is OpenAI's current
    #: image model and the successor to dall-e-3.
    model: str = "gpt-image-1"
    size: Literal["auto", "1024x1024", "1536x1024", "1024x1536"] | None = "1024x1024"
    quality: Literal["auto", "low", "medium", "high"] | None = "auto"
    n: int = 1
    #: OpenAI-compatible images endpoint (tool config; was OPENAI_BASE_URL).
    base_url: str = "https://api.openai.com/v1"
    api_key: str | None = Field(default=None, repr=False, exclude=True)

    env_vars: list[EnvVar] = Field(
        default_factory=lambda: [
            EnvVar(
                name="OPENAI_API_KEY",
                description="API key for the image generation endpoint",
                required=True,
            ),
        ]
    )

    def _run(self, **kwargs: Any) -> str:
        image_description = kwargs.get("image_description")
        if not image_description:
            return "Image description is required."

        api_key = self.api_key
        if not api_key:
            return (
                "No API key configured for image generation. Add OPENAI_API_KEY "
                "in the API Keys settings."
            )

        base_url = (self.base_url or "https://api.openai.com/v1").rstrip("/")
        payload: dict[str, Any] = {
            "model": self.model,
            "prompt": image_description,
            "n": self.n,
        }
        # Only send the optional knobs when set: models disagree about which
        # values they accept, and an unsupported one is a hard 400.
        if self.size:
            payload["size"] = self.size
        if self.quality:
            payload["quality"] = self.quality

        try:
            response = _http_json(
                f"{base_url}/images/generations",
                payload,
                {"Authorization": f"Bearer {api_key}"},
                timeout=120,
            )
        except (RuntimeError, ValueError) as e:
            logger.warning(f"[image_generation] request failed: {e}")
            return f"Failed to generate image: {e}"

        data = response.get("data") or []
        if not data:
            return "The endpoint returned no image."

        first = data[0]
        result: dict[str, Any] = {"model": self.model}

        if first.get("url"):
            result["image_url"] = first["url"]
        elif first.get("b64_json"):
            b64 = first["b64_json"]
            # The agent gets a truncated marker; the full payload would swamp the
            # context. It is not kept anywhere else either: the tool result (and so
            # its trace event) carries only this preview and the size.
            result["image_b64_preview"] = b64[:_B64_PREVIEW_CHARS]
            result["image_b64_bytes"] = len(b64)
            result["note"] = (
                "The endpoint returned the image inline as base64; only the first "
                f"{_B64_PREVIEW_CHARS} characters are kept, so the image itself is "
                "not available from this result. Use a model or endpoint that "
                "returns an image URL to get the image."
            )
        else:
            return "The endpoint returned an image in an unrecognized shape."

        if first.get("revised_prompt"):
            result["revised_prompt"] = first["revised_prompt"]

        return json.dumps(result)
