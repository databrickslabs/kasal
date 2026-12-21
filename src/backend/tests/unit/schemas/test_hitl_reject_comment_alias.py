"""Reject takes ``comment`` like approve does (``reason`` stays canonical).

Marketplace test 2026-12-21: approve took ``comment``, reject only ``reason``.
"""

import pytest

from src.schemas.hitl import HITLRejectRequest


class TestRejectRequestField:
    def test_reason_still_works(self):
        assert HITLRejectRequest(reason="not good").reason == "not good"

    def test_comment_is_accepted_like_on_approve(self):
        request = HITLRejectRequest.model_validate({"comment": "not good"})
        assert request.reason == "not good"

    def test_a_reason_is_still_required(self):
        with pytest.raises(ValueError):
            HITLRejectRequest.model_validate({})

    def test_unknown_fields_are_still_refused(self):
        with pytest.raises(ValueError):
            HITLRejectRequest.model_validate({"reason": "x", "bogus": 1})
