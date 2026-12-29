"""Group contexts and the admin-check patch shared by the memory backend router tests."""

import contextlib
from unittest.mock import patch


class AdminCtx:
    user_role = "admin"
    primary_group_id = "g1"
    group_email = "admin@example.com"


class RegularCtx:
    user_role = "regular"
    primary_group_id = "g1"
    group_email = "user@example.com"


def admin_ctx():
    return AdminCtx()


def regular_ctx():
    return RegularCtx()


# Patch is_workspace_admin to control admin status in tests.
# Each router module binds the name at import time, so patching only the
# source module (src.utils.permissions) would leave those bindings untouched —
# the patch has to land on every module that imports it.
ADMIN_CHECK_SITES = (
    "src.api.memory_backend.configs_router.is_workspace_admin",
    "src.api.memory_backend.lakebase_router.is_workspace_admin",
)


@contextlib.contextmanager
def patch_admin(is_admin: bool):
    with contextlib.ExitStack() as stack:
        for target in ADMIN_CHECK_SITES:
            stack.enter_context(patch(target, return_value=is_admin))
        yield
