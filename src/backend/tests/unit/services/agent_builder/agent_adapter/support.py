"""Agent and run configs shared by the create_agent suites."""

BASE_CONFIG = {
    "role": "Data Analyst",
    "goal": "Produce accurate reports.",
    "backstory": "Expert analyst with 10 years of experience.",
    "verbose": True,
    "allow_delegation": False,
}


GLOBAL_CONFIG = {"group_id": "test-group-xyz", "api_keys": {}}
