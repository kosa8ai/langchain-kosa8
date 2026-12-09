"""Tests for the Deep Agents Code sandbox provider (no network).

The provider runs against the fake kosa8 Cloud API in ``tests/fake_cloud.py``.
Tests that need the real registry from ``deepagents-code`` skip without it.
"""

from __future__ import annotations

import importlib.metadata
import importlib.util
import logging
from pathlib import Path
from typing import Any

import httpx
import pytest
from deepagents.backends.protocol import SandboxBackendProtocol

import langchain_kosa8
from langchain_kosa8 import AsyncKosa8Client, Kosa8Client, Kosa8Error, Kosa8PaymentRequiredError, Kosa8Sandbox
from langchain_kosa8 import provider as provider_mod
from langchain_kosa8.provider import ENTRY_POINT_GROUP, Kosa8SandboxProvider, SandboxNotFoundError
from tests.fake_cloud import FakeCloud

HAS_DCODE = importlib.util.find_spec("deepagents_code") is not None
needs_dcode = pytest.mark.skipif(not HAS_DCODE, reason="deepagents-code is not installed (it needs Python 3.14)")

ENV_NAMES = (
    "KOSA8_API_KEY",
    "KOSA8_CLOUD_URL",
    "KOSA8_SANDBOX_TEMPLATE",
    "KOSA8_SANDBOX_REGION",
    "KOSA8_SANDBOX_TTL_S",
    "KOSA8_SANDBOX_SLEEP_AFTER_S",
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """No real key or setting leaks in from the shell running the tests."""
    for name in ENV_NAMES:
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv("DEEPAGENTS_CODE_" + name, raising=False)


@pytest.fixture
def cloud(tmp_path: Path) -> FakeCloud:
    return FakeCloud(files_root=str(tmp_path))


@pytest.fixture
def local(tmp_path: Path) -> dict[str, Any]:
    """Backend options that make the fake's local "sandbox" the test folder."""
    return {"workspace": str(tmp_path), "persist_dirs": []}


def make_provider(cloud: FakeCloud, tmp_path: Path, **kwargs: Any) -> Kosa8SandboxProvider:
    client = Kosa8Client(api_key=cloud.api_key, http_client=cloud.client(), files_root=str(tmp_path))
    aclient = AsyncKosa8Client(api_key=cloud.api_key, http_client=cloud.async_client(), files_root=str(tmp_path))
    kwargs.setdefault("env", {})
    return Kosa8SandboxProvider(api_key=cloud.api_key, client=client, async_client=aclient, **kwargs)


def create_bodies(cloud: FakeCloud) -> list[Any]:
    return [body for method, path, body in cloud.requests if method == "POST" and path == "/v1/sandboxes"]


# Entry point -------------------------------------------------------------------


def test_entry_point_is_registered() -> None:
    eps = importlib.metadata.entry_points(group=ENTRY_POINT_GROUP)
    kosa8 = [ep for ep in eps if ep.name == "kosa8"]
    assert len(kosa8) == 1
    assert kosa8[0].value == "langchain_kosa8.provider:Kosa8SandboxProvider"
    assert kosa8[0].load() is Kosa8SandboxProvider
    assert ENTRY_POINT_GROUP == "deepagents_code.sandbox_providers"


def test_entry_point_builds_with_no_arguments_and_no_key() -> None:
    # The registry calls `entry.load()()` and reads `metadata`, before any key is needed.
    provider = importlib.metadata.entry_points(group=ENTRY_POINT_GROUP)["kosa8"].load()()
    meta = provider.metadata
    assert meta.name == "kosa8"
    assert meta.working_dir == "/workspace"
    assert meta.supports_sandbox_id is True
    assert meta.supports_snapshot_name is False
    assert meta.backend_module == "langchain_kosa8"
    assert meta.install is not None and (meta.install.kind, meta.install.name) == ("package", "langchain-kosa8")


def test_package_exports_provider_lazily() -> None:
    assert langchain_kosa8.Kosa8SandboxProvider is Kosa8SandboxProvider
    assert "Kosa8SandboxProvider" in langchain_kosa8.__all__
    assert langchain_kosa8.__version__ == "0.3.0"
    with pytest.raises(AttributeError):
        _ = langchain_kosa8.NoSuchThing  # type: ignore[attr-defined]


@needs_dcode
def test_is_a_deepagents_code_provider() -> None:
    from deepagents_code.integrations import sandbox_provider as dc

    assert provider_mod.HAS_DEEPAGENTS_CODE
    assert issubclass(Kosa8SandboxProvider, dc.SandboxProvider)
    assert isinstance(Kosa8SandboxProvider().metadata, dc.SandboxProviderMetadata)
    assert SandboxNotFoundError is dc.SandboxNotFoundError


@needs_dcode
def test_deepagents_code_registry_finds_kosa8() -> None:
    from deepagents_code.integrations.sandbox_config import SandboxConfig
    from deepagents_code.integrations.sandbox_registry import SandboxRegistry

    registry = SandboxRegistry(config=SandboxConfig())
    assert "kosa8" in registry.available_providers()
    assert registry.is_available("kosa8")
    meta = registry.get_metadata("kosa8")
    assert meta is not None and meta.working_dir == "/workspace" and meta.supports_sandbox_id
    assert isinstance(registry.create_provider("kosa8"), Kosa8SandboxProvider)


@needs_dcode
def test_deepagents_code_preflight_and_working_dir(monkeypatch: pytest.MonkeyPatch) -> None:
    from deepagents_code.integrations import sandbox_factory
    from deepagents_code.integrations.sandbox_config import SandboxConfig
    from deepagents_code.integrations.sandbox_registry import SandboxRegistry

    monkeypatch.setattr(sandbox_factory, "_get_registry", lambda: SandboxRegistry(config=SandboxConfig()))
    sandbox_factory.verify_sandbox_deps("kosa8")  # langchain_kosa8 is importable: no error
    assert sandbox_factory.get_default_working_dir("kosa8") == "/workspace"


@needs_dcode
def test_deepagents_code_create_sandbox_end_to_end(monkeypatch: pytest.MonkeyPatch, cloud: FakeCloud, tmp_path: Path) -> None:
    """`dcode --sandbox kosa8`'s own code path: registry -> provider -> backend -> delete."""
    from deepagents_code.integrations import sandbox_factory
    from deepagents_code.integrations.sandbox_config import SandboxConfig
    from deepagents_code.integrations.sandbox_registry import SandboxRegistry

    monkeypatch.setattr(sandbox_factory, "_get_registry", lambda: SandboxRegistry(config=SandboxConfig()))
    monkeypatch.setenv("KOSA8_API_KEY", cloud.api_key)
    real_client = Kosa8Client

    def fake_client(api_key: str | None = None, **kwargs: Any) -> Kosa8Client:
        kwargs.setdefault("http_client", cloud.client())
        return real_client(api_key, **kwargs)

    monkeypatch.setattr(provider_mod, "Kosa8Client", fake_client)
    monkeypatch.setattr("langchain_kosa8.sandbox.Kosa8Client", fake_client)

    params = {"workspace": str(tmp_path), "persist_dirs": [], "files_api": False}
    with sandbox_factory.create_sandbox("kosa8", params=params) as backend:
        assert isinstance(backend, Kosa8Sandbox)
        sid = backend.id
        assert backend.execute("echo ok").output.strip() == "ok"
        assert cloud.sandboxes[sid]["state"] == "running"
    assert cloud.sandboxes[sid]["state"] == "deleted"
    assert create_bodies(cloud) == [{"template": "python"}]


# Create / get / delete ----------------------------------------------------------


def test_create_runs_commands(cloud: FakeCloud, tmp_path: Path, local: dict[str, Any]) -> None:
    provider = make_provider(cloud, tmp_path)
    backend = provider.get_or_create(**local)
    assert isinstance(backend, Kosa8Sandbox)
    assert isinstance(backend, SandboxBackendProtocol)
    assert backend.id in cloud.sandboxes
    r = backend.execute("echo ok")
    assert (r.exit_code, r.output.strip()) == (0, "ok")
    assert create_bodies(cloud) == [{"template": "python"}]


def test_create_waits_for_a_cold_boot(cloud: FakeCloud, tmp_path: Path, local: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("langchain_kosa8._kosa8.CREATE_POLL_S", 0.0)
    cloud.boot_polls = 2
    backend = make_provider(cloud, tmp_path).get_or_create(**local)
    assert cloud.sandboxes[backend.id]["state"] == "running"


def test_create_options_from_params(cloud: FakeCloud, tmp_path: Path, local: dict[str, Any]) -> None:
    provider = make_provider(cloud, tmp_path)
    backend = provider.get_or_create(template="node", region="eu-hel1", ttl_s=3600, sleep_after_s=600, command_timeout=42, **local)
    assert create_bodies(cloud) == [{"template": "node", "region": "eu-hel1", "sleep_after_s": 600, "ttl_s": 3600}]
    assert isinstance(backend, Kosa8Sandbox)
    assert backend._default_timeout == 42


def test_create_options_from_env(cloud: FakeCloud, tmp_path: Path, local: dict[str, Any]) -> None:
    env = {
        "KOSA8_SANDBOX_TEMPLATE": "base",
        "KOSA8_SANDBOX_REGION": "us-east",
        "KOSA8_SANDBOX_TTL_S": "900",
        "KOSA8_SANDBOX_SLEEP_AFTER_S": "0",
    }
    make_provider(cloud, tmp_path, env=env).get_or_create(**local)
    assert create_bodies(cloud) == [{"template": "base", "region": "us-east", "sleep_after_s": 0, "ttl_s": 900}]


def test_params_override_env(cloud: FakeCloud, tmp_path: Path, local: dict[str, Any]) -> None:
    make_provider(cloud, tmp_path, env={"KOSA8_SANDBOX_TEMPLATE": "base"}).get_or_create(template="python", **local)
    assert create_bodies(cloud) == [{"template": "python"}]


def test_bad_number_in_env(cloud: FakeCloud, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="KOSA8_SANDBOX_TTL_S"):
        make_provider(cloud, tmp_path, env={"KOSA8_SANDBOX_TTL_S": "an hour"}).get_or_create()
    assert create_bodies(cloud) == []


def test_unknown_options_are_logged_and_timeout_ignored(
    cloud: FakeCloud, tmp_path: Path, local: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING, logger="langchain_kosa8.provider"):
        backend = make_provider(cloud, tmp_path).get_or_create(timeout=180, colour="blue", **local)
    assert "colour" in caplog.text
    assert "timeout" not in caplog.text
    assert isinstance(backend, Kosa8Sandbox) and backend._default_timeout == 30 * 60


def test_attach_to_existing(cloud: FakeCloud, tmp_path: Path, local: dict[str, Any]) -> None:
    provider = make_provider(cloud, tmp_path)
    first = provider.get_or_create(**local)
    again = provider.get_or_create(sandbox_id=first.id, **local)
    assert again.id == first.id
    assert len(create_bodies(cloud)) == 1
    assert again.execute("echo ok").output.strip() == "ok"


def test_attach_to_a_sleeping_sandbox(cloud: FakeCloud, tmp_path: Path, local: dict[str, Any]) -> None:
    provider = make_provider(cloud, tmp_path)
    sid = provider.get_or_create(**local).id
    cloud.sandboxes[sid]["state"] = "sleeping"
    assert provider.get_or_create(sandbox_id=sid, **local).execute("echo ok").output.strip() == "ok"


def test_attach_to_missing_raises_not_found(cloud: FakeCloud, tmp_path: Path) -> None:
    with pytest.raises(SandboxNotFoundError) as exc:
        make_provider(cloud, tmp_path).get_or_create(sandbox_id="sbx_nope")
    assert isinstance(exc.value.__cause__, Kosa8Error)
    assert exc.value.__cause__.status == 404


def test_attach_to_deleted_raises_not_found(cloud: FakeCloud, tmp_path: Path, local: dict[str, Any]) -> None:
    provider = make_provider(cloud, tmp_path)
    sid = provider.get_or_create(**local).id
    provider.delete(sandbox_id=sid)
    with pytest.raises(SandboxNotFoundError):
        provider.get_or_create(sandbox_id=sid)


def test_attach_to_failed_state_raises_not_found(cloud: FakeCloud, tmp_path: Path, local: dict[str, Any]) -> None:
    provider = make_provider(cloud, tmp_path)
    sid = provider.get_or_create(**local).id
    cloud.sandboxes[sid]["state"] = "error"
    with pytest.raises(SandboxNotFoundError, match="error"):
        provider.get_or_create(sandbox_id=sid)


def test_delete_and_delete_again(cloud: FakeCloud, tmp_path: Path, local: dict[str, Any]) -> None:
    provider = make_provider(cloud, tmp_path)
    sid = provider.get_or_create(**local).id
    provider.delete(sandbox_id=sid)
    assert cloud.sandboxes[sid]["state"] == "deleted"
    provider.delete(sandbox_id=sid)  # already gone: not an error
    provider.delete(sandbox_id="sbx_never_existed")


def test_payment_required_is_not_hidden(tmp_path: Path) -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        body = {"error": "payment_required", "message": "add a card", "upgrade_url": "https://app.kosa8.com/billing"}
        return httpx.Response(402, json=body)

    client = Kosa8Client(api_key="k", http_client=httpx.Client(transport=httpx.MockTransport(handle)))
    provider = Kosa8SandboxProvider(api_key="k", client=client, env={})
    with pytest.raises(Kosa8PaymentRequiredError) as exc:
        provider.get_or_create()
    assert exc.value.upgrade_url == "https://app.kosa8.com/billing"


# Async -------------------------------------------------------------------------


async def test_async_create_attach_delete(cloud: FakeCloud, tmp_path: Path, local: dict[str, Any]) -> None:
    provider = make_provider(cloud, tmp_path)
    backend = await provider.aget_or_create(template="python", **local)
    assert isinstance(backend, Kosa8Sandbox)
    r = await backend.aexecute("echo ok")
    assert (r.exit_code, r.output.strip()) == (0, "ok")
    again = await provider.aget_or_create(sandbox_id=backend.id, **local)
    assert again.id == backend.id
    await provider.adelete(sandbox_id=backend.id)
    assert cloud.sandboxes[backend.id]["state"] == "deleted"
    with pytest.raises(SandboxNotFoundError):
        await provider.aget_or_create(sandbox_id=backend.id)
    await provider.adelete(sandbox_id=backend.id)


# Keys and environment -------------------------------------------------------------


def test_missing_key_fails_on_use_not_on_build(cloud: FakeCloud) -> None:
    provider = Kosa8SandboxProvider(env={})
    assert provider.metadata.name == "kosa8"
    with pytest.raises(Kosa8Error, match="KOSA8_API_KEY"):
        provider.get_or_create()
    with pytest.raises(Kosa8Error, match="KOSA8_API_KEY"):
        provider.delete(sandbox_id="sbx_1")
    assert cloud.requests == []


async def test_missing_key_fails_on_use_async() -> None:
    provider = Kosa8SandboxProvider(env={})
    with pytest.raises(Kosa8Error, match="KOSA8_API_KEY"):
        await provider.aget_or_create()


def test_key_and_url_from_env_mapping() -> None:
    provider = Kosa8SandboxProvider(env={"KOSA8_API_KEY": "k8c_live_abc", "KOSA8_CLOUD_URL": "http://localhost:8787/"})
    assert provider._key() == "k8c_live_abc"
    client = provider._sync_client()
    assert client.base_url == "http://localhost:8787"
    assert "k8c_live_abc" not in repr(provider) and "k8c_live_abc" not in repr(client)


def test_prefixed_env_wins_and_empty_prefixed_hides() -> None:
    env = {"KOSA8_API_KEY": "plain", "DEEPAGENTS_CODE_KOSA8_API_KEY": "prefixed"}
    assert Kosa8SandboxProvider(env=env)._key() == "prefixed"
    hidden = Kosa8SandboxProvider(env={"KOSA8_API_KEY": "plain", "DEEPAGENTS_CODE_KOSA8_API_KEY": ""})
    with pytest.raises(Kosa8Error):
        hidden._key()


def test_argument_beats_env() -> None:
    provider = Kosa8SandboxProvider(api_key="arg", base_url="http://127.0.0.1:1", env={"KOSA8_API_KEY": "env"})
    assert provider._key() == "arg"
    assert provider._sync_client().base_url == "http://127.0.0.1:1"


def test_http_address_is_refused() -> None:
    provider = Kosa8SandboxProvider(env={"KOSA8_API_KEY": "k", "KOSA8_CLOUD_URL": "http://api.example.com"})
    with pytest.raises(Kosa8Error, match="https"):
        provider.delete(sandbox_id="sbx_1")


def test_process_env_is_read(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KOSA8_API_KEY", "from-process")
    assert Kosa8SandboxProvider()._key() == "from-process"
    monkeypatch.setenv("DEEPAGENTS_CODE_KOSA8_API_KEY", "from-prefixed")
    assert Kosa8SandboxProvider()._key() == "from-prefixed"


def test_imports_without_deepagents_code() -> None:
    """On Python < 3.14 there is no deepagents-code; the provider still works on stand-ins."""
    import subprocess
    import sys

    code = (
        "import sys; sys.modules['deepagents_code'] = None\n"
        "from langchain_kosa8.provider import HAS_DEEPAGENTS_CODE, Kosa8SandboxProvider, SandboxNotFoundError\n"
        "assert not HAS_DEEPAGENTS_CODE\n"
        "p = Kosa8SandboxProvider(env={})\n"
        "assert p.metadata.name == 'kosa8' and p.metadata.working_dir == '/workspace'\n"
        "assert issubclass(SandboxNotFoundError, Exception)\n"
        "print('ok')\n"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False, cwd=Path(__file__).parents[2])
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == "ok"
