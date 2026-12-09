"""The Deep Agents Code provider against kosa8 Cloud.

Skipped unless KOSA8_API_KEY is set. Creates one small sandbox, runs
`echo ok`, and deletes it.
"""

from __future__ import annotations

import os

import pytest

from langchain_kosa8 import Kosa8SandboxProvider

pytestmark = pytest.mark.skipif(not os.environ.get("KOSA8_API_KEY"), reason="KOSA8_API_KEY is not set")


def test_provider_create_echo_delete() -> None:
    provider = Kosa8SandboxProvider()
    backend = provider.get_or_create(template=os.environ.get("KOSA8_TEMPLATE", "python"), ttl_s=600)
    try:
        result = backend.execute("echo ok")
        assert (result.exit_code, result.output.strip()) == (0, "ok")
        assert provider.get_or_create(sandbox_id=backend.id).id == backend.id
    finally:
        provider.delete(sandbox_id=backend.id)
