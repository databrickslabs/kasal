"""Model catalogue: the models a workspace serves itself (Ollama, vLLM, custom).

Part of ``DEFAULT_MODELS`` (``model_configs``), which seeds the ``model_configs``
table from these definitions; one dictionary per provider, keyed by model key.
"""

from typing import Dict

#: A local Ollama server.
OLLAMA_MODELS: Dict[str, Dict[str, object]] = {
    # --- Ollama ---
    "llama3.2:latest": {
        "name": "llama3.2:latest",
        "temperature": 0.7,
        "provider": "ollama",
        "context_window": 128000,
        "max_output_tokens": 4096,
    },
    "llama2:13b": {
        "name": "llama2:13b",
        "temperature": 0.7,
        "provider": "ollama",
        "context_window": 4096,
        "max_output_tokens": 4096,
    },
    "qwen2.5:32b": {
        "name": "qwen2.5:32b",
        "temperature": 0.7,
        "provider": "ollama",
        "context_window": 32768,
        "max_output_tokens": 4096,
    },
    "mistral-nemo:12b-instruct-2407-q2_K": {
        "name": "mistral-nemo:12b-instruct-2407-q2_K",
        "temperature": 0.7,
        "provider": "ollama",
        "context_window": 8192,
        "max_output_tokens": 4096,
    },
    "llama3.2:3b-text-q8_0": {
        "name": "llama3.2:3b-text-q8_0",
        "temperature": 0.7,
        "provider": "ollama",
        "context_window": 8192,
        "max_output_tokens": 4096,
    },
    "gemma2:27b": {
        "name": "gemma2:27b",
        "temperature": 0.7,
        "provider": "ollama",
        "context_window": 32768,
        "max_output_tokens": 4096,
    },
    "deepseek-r1:32b": {
        "name": "deepseek-r1:32b",
        "temperature": 0.7,
        "provider": "ollama",
        "context_window": 32768,
        "max_output_tokens": 4096,
    },
    "milkey/QwQ-32B-0305:q4_K_M": {
        "name": "milkey/QwQ-32B-0305:q4_K_M",
        "temperature": 0.7,
        "provider": "ollama",
        "context_window": 32768,
        "max_output_tokens": 4096,
    },
}


#: A self-hosted vLLM server.
VLLM_MODELS: Dict[str, Dict[str, object]] = {
    # --- vLLM (self-hosted, OpenAI-compatible) ---
    "deepseek-r1-70b": {
        "name": "deepseek-r1-70b",
        "temperature": 0.6,
        "provider": "vllm",
        "context_window": 32768,
        "max_output_tokens": 4096,
    },
    "Qwen3-Coder-30B-A3B-Instruct": {
        # Self-hosted via vLLM (provider=vllm, endpoint from VLLM_BASE_URL).
        # `name` is BOTH the UI label and the model id sent to the serving endpoint,
        # so vLLM --served-model-name must match it exactly.
        "name": "Qwen3-Coder-30B-A3B-Instruct",
        "temperature": 0.6,
        "provider": "vllm",
        # Qwen3-Coder-30B-A3B is a MoE (~3.3B active): newer, faster and more
        # reliable at the A2UI JSON format than dense 32B/14B models. Served from the
        # AWQ-4bit build (cpatonn/...-AWQ-4bit). context_window=28672 MUST match vLLM
        # --max-model-len: vLLM enforces prompt_tokens + max_tokens <= max-model-len
        # and 400s "passed N input and requested M output" otherwise, so the window
        # has to cover a large prompt PLUS max_output_tokens. At 0.85 util the
        # GPU (shared with Ollama's embedder) fits ~31.8K of KV, so 28672 leaves
        # margin. vLLM MUST be launched with --enable-auto-tool-choice
        # --tool-call-parser qwen3_coder, else CrewAI planning/reasoning (which force
        # tool_choice="function") 400 with "requires --tool-call-parser to be set".
        # vLLM keeps legacy served-name aliases so older runs still resolve.
        "context_window": 28672,
        # 4096, not 8192, and the number is derived rather than picked.
        #
        # Compaction triggers at 0.85 x window (24,371 tokens) but does not
        # account for the output request, while what the server actually serves
        # is window - max_tokens. At 8192 that ceiling is 20,480 — BELOW the
        # compaction threshold — so a tool-heavy conversation between 20,480 and
        # 24,371 tokens is too big to serve and too small to be compacted. Every
        # attempt 400s with "passed N input and requested 8192 output", the agent
        # retries at the same size, and the run loops until it fails. Observed on
        # a 4-tool-call knowledge-search turn: 20,481 + 8,192 = one token over.
        #
        # Keeping max_output <= 15% of the window (4,300 here) puts the servable
        # input ceiling (24,576) ABOVE the compaction threshold, so the trimmer
        # always gets to act first. A ~3B-active MoE producing a 20k-token prompt
        # AND an 8k answer was not a real working point anyway.
        "max_output_tokens": 4096,
        # No `frequency_penalty` here: measured on this endpoint it made
        # repetition worse, not better (clean stop at 2,343 tokens without it;
        # truncated at 4,096 with 0.3). See services/llm/params.py.
    },
}


#: Other self-hosted, OpenAI-compatible endpoints.
CUSTOM_MODELS: Dict[str, Dict[str, object]] = {
    # --- Custom (self-hosted, OpenAI-compatible) ---
    "KAT-Coder-V2.5-Dev": {
        # Self-hosted via custom provider — endpoint from KAT_BASE_URL,
        # key = KAT_API_KEY in the API Keys service.
        "name": "KAT-Coder-V2.5-Dev",
        "temperature": 0.6,
        "provider": "custom",
        "context_window": 131072,
        "max_output_tokens": 8192,
    },
}
