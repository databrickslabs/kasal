"""surface_checks: the catalog check, the quiz bar and the theme repair, at their edges."""

from src.services.a2ui.surface_checks import (
    drop_unsafe_theme,
    quiz_needs_work,
    validate_surface,
)

CATALOG = {"components": {"Markdown": {}, "Quiz": {}}}


def _surface(**extra):
    return {
        "root": "r",
        "components": [{"id": "r", "component": "Markdown"}],
        **extra,
    }


def test_a_catalog_without_a_components_map_allows_nothing():
    assert validate_surface(_surface(), CATALOG) is True
    assert validate_surface(_surface(), {"components": ["Markdown"]}) is False
    assert validate_surface(_surface(), {}) is False


def test_a_root_that_names_no_component_is_invalid():
    assert validate_surface(_surface(root="missing"), CATALOG) is False


def test_a_theme_that_is_not_a_map_is_dropped():
    assert "theme" not in drop_unsafe_theme(_surface(theme="url(https://example.com)"))


def test_only_hex_colours_survive_a_theme():
    payload = drop_unsafe_theme(
        _surface(theme={"panel": " #112233 ", "text": "url(https://example.com/x)"})
    )

    assert payload["theme"] == {"panel": "#112233"}


def _quiz(answer):
    question = {
        "question": "Which?",
        "options": ["a", "b", "c", "d"],
        "answer": answer,
    }
    return {
        "surfaceKind": "quiz",
        "root": "q",
        "components": [{"id": "q", "component": "Quiz", "questions": [question] * 3}],
    }


def test_a_quiz_whose_answers_are_missing_needs_work():
    assert quiz_needs_work(_quiz(None)) is True
    assert quiz_needs_work(_quiz(True)) is True
    assert quiz_needs_work(_quiz("1")) is False
