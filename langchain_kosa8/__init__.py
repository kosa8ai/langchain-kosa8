"""kosa8 Cloud sandboxes for LangChain Deep Agents."""

from typing import TYPE_CHECKING, Any

from langchain_kosa8._kosa8 import (
    AsyncKosa8Client,
    Kosa8Client,
    Kosa8Error,
    Kosa8ExecTimeoutError,
    Kosa8NotSupportedError,
    Kosa8OrgFrozenError,
    Kosa8PaymentRequiredError,
    Kosa8RateLimitError,
    Kosa8TimeoutError,
)
from langchain_kosa8.sandbox import Kosa8Sandbox

if TYPE_CHECKING:
    from langchain_kosa8.provider import Kosa8SandboxProvider

__all__ = [
    "AsyncKosa8Client",
    "Kosa8Client",
    "Kosa8Error",
    "Kosa8ExecTimeoutError",
    "Kosa8NotSupportedError",
    "Kosa8OrgFrozenError",
    "Kosa8PaymentRequiredError",
    "Kosa8RateLimitError",
    "Kosa8Sandbox",
    "Kosa8SandboxProvider",
    "Kosa8TimeoutError",
]

__version__ = "0.3.0"


def __getattr__(name: str) -> Any:
    # Lazy, so `import langchain_kosa8` does not import deepagents-code when it is installed.
    if name == "Kosa8SandboxProvider":
        from langchain_kosa8.provider import Kosa8SandboxProvider

        return Kosa8SandboxProvider
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
