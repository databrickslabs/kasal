"""What the image tool says about an inline (base64) image is what it keeps."""

import json
from unittest.mock import patch

from src.services.tools.image_generation import _B64_PREVIEW_CHARS, ImageGenerationTool


def _run(data):
    tool = ImageGenerationTool(api_key="k")
    with patch(
        "src.services.tools.image_generation._http_json", return_value={"data": data}
    ):
        return tool._run(image_description="a red circle")


def test_an_inline_image_is_a_preview_and_says_the_image_is_not_kept():
    """The note claimed "the full payload is on the tool-result event"; only the
    preview and its size are kept anywhere."""
    out = json.loads(_run([{"b64_json": "A" * 5000}]))
    assert len(out["image_b64_preview"]) == _B64_PREVIEW_CHARS
    assert out["image_b64_bytes"] == 5000
    assert "tool-result event" not in out["note"]
    assert "not available" in out["note"]
    assert "A" * 5000 not in json.dumps(out)


def test_a_url_image_returns_the_url():
    out = json.loads(_run([{"url": "https://example.com/i.png"}]))
    assert out["image_url"] == "https://example.com/i.png"
