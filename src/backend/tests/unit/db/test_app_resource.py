"""``resource_url``: the Lakebase resource's URL carries no password.

The engine's ``do_connect`` listener supplies the OAuth token as the password on
every connection, so a password written into the URL was never used and only
looked like a hard-coded credential.
"""

from sqlalchemy.engine import make_url

from src.db.app_resource import resource_url
from src.utils.databricks_app import LakebaseAppResource


def test_resource_url_has_no_password():
    resource = LakebaseAppResource(
        host="lb.example.com", database="kasal", user="app-sp", port=5433
    )

    url = make_url(resource_url(resource))

    assert url.password is None
    assert url.drivername == "postgresql+asyncpg"
    assert (url.username, url.host, url.port, url.database) == (
        "app-sp",
        "lb.example.com",
        5433,
        "kasal",
    )


def test_resource_url_keeps_an_email_user_intact():
    resource = LakebaseAppResource(
        host="lb.example.com", database="kasal", user="someone@example.com"
    )

    url = make_url(resource_url(resource))

    assert url.username == "someone@example.com"
    assert url.host == "lb.example.com"
    assert url.password is None
