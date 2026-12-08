"""Findings about the server a command sends its run to, and about the sign-in.

Everything a run sends goes to ``server.url``, so the address is checked here
(``server_problems``), where the person at the keyboard confirms the host.
``sign_in_problems`` reminds of a profile token that a long run outlives.
"""

from typing import Sequence
from urllib.parse import urlsplit

from kasal.sdk.problems import SETTINGS, Problem, block, warn
from kasal.sdk.settings import RunSpec, Settings
from kasal.sdk.transport import TransportError, server_address

# Hosts on this machine: a server there needs no --allow-host.
LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
# A Databricks CLI profile yields an OAuth token that lasts about an hour, and
# an in-process run receives it once. Past this many minutes a run can outlive it.
PROFILE_TOKEN_MINUTES = 45


def server_problems(settings: Settings, allow_hosts: Sequence[str]) -> list[Problem]:
    """A deployed server the command line did not name.

    Everything a run sends goes to ``server.url``: the Databricks sign-in and,
    inside the crew, every credential of the run. The address is read from the
    settings file or ``KASAL_SERVER_URL``, either of which someone else may
    have set, so the host has to be confirmed where only the person at the
    keyboard writes: ``--allow-host``. A server on this machine needs none.
    """
    url = settings.server.url
    if not url:
        return []
    try:
        host = (urlsplit(url).hostname or "").rstrip(".").lower()
    except ValueError:
        host = ""
    if not host:
        return [
            block(
                SETTINGS,
                f"server.url {url!r} is not an address — write it as "
                "https://HOST, or leave it empty to run in-process",
            )
        ]
    try:
        server_address(url)  # the same refusal the run makes: scheme, user name
    except TransportError as refused:
        return [block(SETTINGS, str(refused))]
    allowed = {name.strip().rstrip(".").lower() for name in allow_hosts}
    if host in LOCAL_HOSTS or host in allowed:
        return []
    return [
        block(
            SETTINGS,
            f"server.url sends this run, its credentials included, to {host} — "
            f"if that is your Kasal, confirm it on the command line: "
            f"--allow-host {host}",
        )
    ]


def sign_in_problems(settings: Settings, specs: Sequence[RunSpec]) -> list[Problem]:
    """One reminder for the runs that may outlive the sign-in they start with."""
    if settings.server.url or settings.databricks.auth != "profile":
        return []
    long_runs = [
        spec.name for spec in specs if spec.timeout_minutes > PROFILE_TOKEN_MINUTES
    ]
    if not long_runs:
        return []
    return [
        warn(
            SETTINGS,
            f"{', '.join(long_runs)} may run longer than {PROFILE_TOKEN_MINUTES} "
            "minutes (timeout_minutes) and sign in with a CLI profile, whose token "
            "lasts about an hour and is not renewed — for a long run use "
            "databricks.auth: env with a service principal",
        )
    ]
