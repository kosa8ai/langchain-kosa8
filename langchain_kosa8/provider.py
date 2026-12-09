"""kosa8 Cloud as a Deep Agents Code sandbox provider.

Deep Agents Code (`dcode`, the `deepagents-code` package) finds third-party
sandboxes through the `deepagents_code.sandbox_providers` entry-point group.
This package registers `Kosa8SandboxProvider` there under the name `kosa8`, so
with both installed:

    dcode --sandbox kosa8

starts a kosa8 Cloud sandbox for the session and deletes it at the end.

`deepagents-code` is optional (it needs Python 3.14). Without it this module
still imports, on small stand-ins for its base classes, so the provider can be
used and tested on its own; the registry only ever loads it when
`deepagents-code` is installed.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from langchain_kosa8._kosa8 import (
    DEFAULT_WORKSPACE,
    AsyncKosa8Client,
    Kosa8Client,
    Kosa8Error,
)
from langchain_kosa8.sandbox import DEFAULT_TEMPLATE, Kosa8Sandbox

if TYPE_CHECKING:
    from deepagents.backends.protocol import SandboxBackendProtocol

logger = logging.getLogger(__name__)

PROVIDER_NAME = "kosa8"
ENTRY_POINT_GROUP = "deepagents_code.sandbox_providers"
ENV_PREFIX = "DEEPAGENTS_CODE_"

try:
    from deepagents_code.integrations.sandbox_provider import (
        SandboxInstallHint,
        SandboxNotFoundError,
        SandboxProvider,
        SandboxProviderMetadata,
    )

    HAS_DEEPAGENTS_CODE = True
except ImportError:  # deepagents-code is optional; keep the same shapes without it.
    import asyncio
    from abc import ABC, abstractmethod

    HAS_DEEPAGENTS_CODE = False

    @dataclass(frozen=True)
    class SandboxInstallHint:  # type: ignore[no-redef]
        kind: Literal["extra", "package"]
        name: str

    @dataclass(frozen=True)
    class SandboxProviderMetadata:  # type: ignore[no-redef]
        name: str
        working_dir: str
        install: SandboxInstallHint | None = None
        supports_sandbox_id: bool = True
        supports_snapshot_name: bool = False
        backend_module: str | None = None

    class SandboxError(Exception):
        """Base error for sandbox provider operations."""

    class SandboxNotFoundError(SandboxError):  # type: ignore[no-redef]
        """Raised when the requested sandbox cannot be found."""

    class SandboxProvider(ABC):  # type: ignore[no-redef]
        @property
        def metadata(self) -> SandboxProviderMetadata | None:
            return None

        @abstractmethod
        def get_or_create(self, *, sandbox_id: str | None = None, **kwargs: Any) -> SandboxBackendProtocol: ...

        @abstractmethod
        def delete(self, *, sandbox_id: str, **kwargs: Any) -> None: ...

        async def aget_or_create(self, *, sandbox_id: str | None = None, **kwargs: Any) -> SandboxBackendProtocol:
            return await asyncio.to_thread(self.get_or_create, sandbox_id=sandbox_id, **kwargs)

        async def adelete(self, *, sandbox_id: str, **kwargs: Any) -> None:
            await asyncio.to_thread(self.delete, sandbox_id=sandbox_id, **kwargs)


# Options `get_or_create()` takes, from `[sandboxes.providers.kosa8.params]` in
# `~/.deepagents/config.toml` or from the caller.
_CREATE_OPTIONS = frozenset({"template", "region", "sleep_after_s", "ttl_s"})
_BACKEND_OPTIONS = frozenset({"workspace", "persist_dirs", "shell", "stream", "files_api"})
# `timeout` is the startup wait for other providers; kosa8 waits for the boot
# itself (see `Kosa8Client.create_sandbox`), so it is accepted and not used.
_IGNORED_OPTIONS = frozenset({"timeout"})
# Sandbox states that cannot be attached to.
_GONE_STATES = frozenset({"deleted", "deleting", "error", "failed"})


def _env_lookup(environ: Mapping[str, str]) -> Callable[[str], str | None]:
    """`DEEPAGENTS_CODE_<NAME>` overrides `<NAME>`, as in Deep Agents Code.

    A prefixed variable that is present but empty hides the plain one.
    """

    def lookup(name: str) -> str | None:
        prefixed = ENV_PREFIX + name
        value = environ[prefixed] if prefixed in environ else environ.get(name)
        value = (value or "").strip()
        return value or None

    return lookup


def _default_resolver() -> Callable[[str], str | None]:
    if HAS_DEEPAGENTS_CODE:
        try:
            from deepagents_code.model_config import resolve_env_var
        except ImportError:  # pragma: no cover - older deepagents-code
            pass
        else:
            return lambda name: (resolve_env_var(name) or "").strip() or None
    return _env_lookup(os.environ)


def _int_env(resolve: Callable[[str], str | None], name: str) -> int | None:
    raw = resolve(name)
    if raw is None:
        return None
    try:
        return int(raw)
    except ValueError as e:
        raise ValueError(f"{name} must be a whole number of seconds, not {raw!r}") from e


class Kosa8SandboxProvider(SandboxProvider):
    """Creates, attaches to and deletes kosa8 Cloud sandboxes for Deep Agents Code.

    Settings come from the environment (each also read as
    `DEEPAGENTS_CODE_<NAME>`, which wins):

    - `KOSA8_API_KEY` (required): kosa8 Cloud API key.
    - `KOSA8_CLOUD_URL`: API address, default `https://api.kosa8.com`.
    - `KOSA8_SANDBOX_TEMPLATE`: template key, default `python`.
    - `KOSA8_SANDBOX_REGION`: region id, default the org's.
    - `KOSA8_SANDBOX_TTL_S`: seconds until kosa8 Cloud deletes the sandbox.
    - `KOSA8_SANDBOX_SLEEP_AFTER_S`: idle seconds before it sleeps.

    `get_or_create()` keyword arguments (or `params` in
    `[sandboxes.providers.kosa8]` of `~/.deepagents/config.toml`) override
    them: `template`, `region`, `ttl_s`, `sleep_after_s`, and the backend
    options `workspace`, `persist_dirs`, `shell`, `stream`, `files_api` and
    `command_timeout` (the default command timeout in seconds).

    The API key is read when a sandbox is first needed, not when the provider
    is built, so the registry can read `metadata` without one.
    """

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        client: Kosa8Client | None = None,
        async_client: AsyncKosa8Client | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        """Build the provider. Deep Agents Code calls it with no arguments.

        Args:
            api_key: kosa8 Cloud API key. Defaults to `KOSA8_API_KEY`.
            base_url: API address. Defaults to `KOSA8_CLOUD_URL`.
            client: A `Kosa8Client` to use for every sync call.
            async_client: An `AsyncKosa8Client` to use for every async call.
            env: Environment to read settings from instead of the process
                environment (with Deep Agents Code's workspace overrides).
        """
        self._resolve = _env_lookup(env) if env is not None else _default_resolver()
        self._api_key = api_key
        self._base_url = base_url
        self._client = client
        self._async_client = async_client
        self._control: Kosa8Client | None = None

    def __repr__(self) -> str:  # never the key
        return "Kosa8SandboxProvider()"

    @property
    def metadata(self) -> SandboxProviderMetadata:
        return SandboxProviderMetadata(
            name=PROVIDER_NAME,
            working_dir=DEFAULT_WORKSPACE,
            install=SandboxInstallHint(kind="package", name="langchain-kosa8"),
            supports_sandbox_id=True,
            supports_snapshot_name=False,
            backend_module="langchain_kosa8",
        )

    # Settings ---------------------------------------------------------------

    def _key(self) -> str:
        key = self._api_key if self._api_key is not None else self._resolve("KOSA8_API_KEY")
        if not key:
            raise Kosa8Error(
                "no kosa8 Cloud API key: set KOSA8_API_KEY (or DEEPAGENTS_CODE_KOSA8_API_KEY). "
                "Create one in the kosa8 app at https://app.kosa8.com."
            )
        return key

    def _url(self) -> str | None:
        return self._base_url if self._base_url is not None else self._resolve("KOSA8_CLOUD_URL")

    def _sync_client(self) -> Kosa8Client:
        """The client for get and delete: the caller's, or one of the provider's own.

        Each backend gets the caller's client too, or else makes its own, so
        closing a backend never closes a client another backend uses.
        """
        if self._client is not None:
            return self._client
        if self._control is None:
            self._control = Kosa8Client(self._key(), base_url=self._url())
        return self._control

    def _split_options(self, kwargs: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        """Split keyword arguments into create options and backend options."""
        create: dict[str, Any] = {
            "template": self._resolve("KOSA8_SANDBOX_TEMPLATE") or DEFAULT_TEMPLATE,
            "region": self._resolve("KOSA8_SANDBOX_REGION"),
            "ttl_s": _int_env(self._resolve, "KOSA8_SANDBOX_TTL_S"),
            "sleep_after_s": _int_env(self._resolve, "KOSA8_SANDBOX_SLEEP_AFTER_S"),
        }
        backend: dict[str, Any] = {}
        for name, value in kwargs.items():
            if name in _CREATE_OPTIONS:
                create[name] = value
            elif name in _BACKEND_OPTIONS:
                backend[name] = value
            elif name == "command_timeout":
                backend["timeout"] = value
            elif name not in _IGNORED_OPTIONS:
                logger.warning("kosa8 sandbox provider: ignoring unknown option %r", name)
        if "persist_dirs" in backend:
            backend["persist_dirs"] = tuple(backend["persist_dirs"])
        return create, backend

    @staticmethod
    def _check_attachable(sandbox_id: str, box: Mapping[str, Any]) -> None:
        if box.get("state") in _GONE_STATES:
            raise SandboxNotFoundError(f"kosa8 sandbox {sandbox_id} is {box.get('state')}")

    # SandboxProvider ---------------------------------------------------------

    def get_or_create(self, *, sandbox_id: str | None = None, **kwargs: Any) -> SandboxBackendProtocol:
        """Attach to `sandbox_id`, or start a new sandbox when it is `None`.

        Raises:
            SandboxNotFoundError: `sandbox_id` does not exist or was deleted.
            Kosa8Error: No API key, or kosa8 Cloud refused the request (a
                `Kosa8PaymentRequiredError` carries `upgrade_url`).
        """
        create, backend = self._split_options(kwargs)
        if sandbox_id:
            client = self._sync_client()
            try:
                box = client.get_sandbox(sandbox_id)
            except Kosa8Error as e:
                if e.status in (404, 410):
                    raise SandboxNotFoundError(sandbox_id) from e
                raise
            self._check_attachable(sandbox_id, box)
            return Kosa8Sandbox(sandbox_id=sandbox_id, api_key=self._key(), base_url=self._url(), client=self._client, **backend)
        return Kosa8Sandbox.create(api_key=self._key(), base_url=self._url(), client=self._client, **create, **backend)

    def delete(self, *, sandbox_id: str, **kwargs: Any) -> None:
        """Delete a sandbox. One that is already gone is not an error."""
        self._sync_client().delete_sandbox(sandbox_id, missing_ok=True)

    async def aget_or_create(self, *, sandbox_id: str | None = None, **kwargs: Any) -> SandboxBackendProtocol:
        """Async version of `get_or_create()`, on the async client."""
        create, backend = self._split_options(kwargs)
        key, url = self._key(), self._url()
        if sandbox_id:
            client = self._async_client or AsyncKosa8Client(key, base_url=url)
            try:
                box = await client.get_sandbox(sandbox_id)
            except Kosa8Error as e:
                if e.status in (404, 410):
                    raise SandboxNotFoundError(sandbox_id) from e
                raise
            finally:
                if self._async_client is None:
                    await client.aclose()
            self._check_attachable(sandbox_id, box)
            return Kosa8Sandbox(sandbox_id=sandbox_id, api_key=key, base_url=url, async_client=self._async_client, **backend)
        return await Kosa8Sandbox.acreate(api_key=key, base_url=url, async_client=self._async_client, **create, **backend)

    async def adelete(self, *, sandbox_id: str, **kwargs: Any) -> None:
        """Async version of `delete()`."""
        if self._async_client is not None:
            await self._async_client.delete_sandbox(sandbox_id, missing_ok=True)
            return
        async with AsyncKosa8Client(self._key(), base_url=self._url()) as client:
            await client.delete_sandbox(sandbox_id, missing_ok=True)


__all__ = [
    "ENTRY_POINT_GROUP",
    "HAS_DEEPAGENTS_CODE",
    "PROVIDER_NAME",
    "Kosa8SandboxProvider",
]
