"""Constants and builders shared by the TemplateGenerationService tests."""

import json

from src.schemas.template_generation import TemplateGenerationRequest

VALID_GROUP_ID = "group-abc-123"


VALID_MODEL_CONFIG = {
    "key": "test-model",
    "name": "test-model",
    "provider": "databricks",
    "temperature": 0.7,
    "context_window": 128000,
    "max_output_tokens": 4000,
    "extended_thinking": False,
    "enabled": True,
}


SYSTEM_MESSAGE = "You are a template generator. Produce JSON with system_template, prompt_template, response_template."


GOOD_LLM_JSON = json.dumps(
    {
        "system_template": "You are {role}.",
        "prompt_template": "Given {goal}, execute the task.",
        "response_template": "Here is the result: {output}",
    }
)


def build_request(**overrides) -> TemplateGenerationRequest:
    defaults = {
        "role": "Data Analyst",
        "goal": "Analyze data trends",
        "backstory": "Expert in data science with 10 years experience",
        "model": "test-model",
    }
    defaults.update(overrides)
    return TemplateGenerationRequest(**defaults)
