"""Kasal without the UI: run exported crews and flows from Python or `kasal run`.

A headless project is three things:

- the crew / flow JSON files, exactly as the UI exports them;
- one settings file (``kasal.yml``) that names the runs, the values put into
  each tool, and where credentials are read from (never the credentials);
- a command, ``kasal run <run>``, or the same from Python::

      import asyncio
      from pathlib import Path
      from kasal.sdk import load_settings, run, validate

      if __name__ == "__main__":  # required: a run starts a child process
          settings = load_settings(Path("kasal.yml"))
          problems = validate(settings, ["config"])
          if not any(problem.blocking for problem in problems):
              outcomes = asyncio.run(run(settings, ["config"], on_event=print))

Kasal runs in-process (no port, no UI) unless ``server.url`` names a deployed
Kasal. Either way the run goes through the same API the UI uses.

**Four things are arguments of ``run`` / ``validate`` (and flags of the command)
and never settings**, because a settings file may come from someone else and
must not decide them for itself: ``allow_hosts`` (which deployed server may
receive the run and its credentials), ``trust`` (allow what only a file you
wrote or reviewed should do), ``replace`` and ``enable_tools`` (change what is
saved on a deployed server). Without them such a run ends as ``REFUSED`` and
nothing was changed.

**Many models, one command.** A ``models:`` list in the settings file (or
``run(..., models=load_models(path))``) runs every named run once per model,
with that model's variables, into ``<output_dir>/<run>/<model>/``::

      outcomes = asyncio.run(
          run(settings, ["config", "generate"], keep_going=True, parallel=4)
      )
      names = [model.name for model in settings.models]
      for result in model_results(outcomes, ["config", "generate"], names):
          print(result.model, result.ok, result.metrics.measures_translated)

``keep_going`` defaults to true for a model list (a plain command stops at the
first failure), ``parallel`` needs a deployed server, ``resume=True`` skips what
succeeded in the last command. Each outcome carries its ``model``, its
``seconds`` and its ``metrics`` (``RunMetrics``: numbers the tools reported,
``None`` where a run reported none).

**The main guard is not optional for an in-process run.** A run executes in a
child process, and that child imports the script again; without the guard the
script would start a second Kasal inside the child. ``local_app`` refuses to
start there and says so.

For a script that needs more than ``run``: ``local_app`` and ``remote_app``
open Kasal (both are ``async with`` blocks that give an HTTP client) and
``KasalClient`` wraps that client: import a definition, start it, wait, read
the result. ``databricks_env`` is the sign-in a profile-based in-process run
passes to ``local_app``.

The modules behind these names (``settings``, ``secrets``, ``definitions``,
``transport``, ``client``, ``artifacts``, ``validation``, ``runner``,
``models``, ``outcomes``, ``summary``) can be imported directly; only what is listed in ``__all__`` is kept stable.

Names are loaded on first use, so ``import kasal.sdk`` is cheap and never needs
the backend; only an in-process run loads it.
"""

from importlib import import_module
from typing import Any

_EXPORTS = {
    "ApprovalRequired": "client",
    "ExistsError": "client",
    "KasalClient": "client",
    "KasalError": "client",
    "Definition": "definitions",
    "DefinitionError": "definitions",
    "load_definition": "definitions",
    "ModelResult": "outcomes",
    "RunMetrics": "outcomes",
    "RunOutcome": "outcomes",
    "model_results": "outcomes",
    "load_models": "models",
    "run": "runner",
    "ResolutionError": "secrets",
    "Resolver": "secrets",
    "ModelSpec": "settings",
    "RunSpec": "settings",
    "Settings": "settings",
    "SettingsError": "settings",
    "load_settings": "settings",
    "TransportError": "transport",
    "databricks_env": "transport",
    "local_app": "transport",
    "remote_app": "transport",
    "Problem": "validation",
    "validate": "validation",
}

__all__ = [
    "ApprovalRequired",
    "Definition",
    "DefinitionError",
    "ExistsError",
    "KasalClient",
    "KasalError",
    "ModelResult",
    "ModelSpec",
    "Problem",
    "ResolutionError",
    "Resolver",
    "RunMetrics",
    "RunOutcome",
    "RunSpec",
    "Settings",
    "SettingsError",
    "TransportError",
    "databricks_env",
    "load_definition",
    "load_models",
    "load_settings",
    "local_app",
    "model_results",
    "remote_app",
    "run",
    "validate",
]


def __getattr__(name: str) -> Any:
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(f"{__name__}.{module}"), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_EXPORTS))
