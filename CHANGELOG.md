# Changelog

## 0.3.0

- kosa8 is a sandbox provider for Deep Agents Code: `dcode --sandbox kosa8`. `Kosa8SandboxProvider` (in `langchain_kosa8.provider`, also exported from `langchain_kosa8`) is registered under the `deepagents_code.sandbox_providers` entry-point group as `kosa8`. It creates a sandbox (or attaches to one with `--sandbox-id`), returns a `Kosa8Sandbox`, and deletes it; the async methods use the async client.
- Settings from `KOSA8_API_KEY`, `KOSA8_CLOUD_URL`, `KOSA8_SANDBOX_TEMPLATE`, `KOSA8_SANDBOX_REGION`, `KOSA8_SANDBOX_TTL_S` and `KOSA8_SANDBOX_SLEEP_AFTER_S`, each also as `DEEPAGENTS_CODE_<NAME>`, or from `params` in `~/.deepagents/config.toml`. The key is read when a sandbox is first needed, so `dcode` can list the provider without one.
- New optional extra `deepagents-code` (Python 3.14 only, as Deep Agents Code itself). Without it the provider module still imports, on stand-in base classes. `deepagents` stays the only Deep Agents dependency.
- The `Kosa8Sandbox` backend and the bundled client are unchanged.

## 0.2.0

- Typed errors from the bundled kosa8 Cloud client: `Kosa8PaymentRequiredError` (402, with `upgrade_url` and `agent_message`), `Kosa8OrgFrozenError` (423), `Kosa8RateLimitError` (429, with `retry_after`), `Kosa8ExecTimeoutError` (an exec cut off by the API's time limit; still a `Kosa8TimeoutError`, so existing handling keeps working) and `Kosa8NotSupportedError` (501). All are exported from `langchain_kosa8`.
- `create_sandbox` checks `ttl_s` (60 s to 90 days) before sending and takes `delete_after` (Unix ms or ISO 8601).
- New client methods, sync and async: `update_sandbox`, `list_sandboxes` / `iter_sandboxes` (cursor paging), `list_files`, `create_checkpoint`, `list_checkpoints`, `rewind_sandbox` and `fork_sandbox`.
- The `Kosa8Sandbox` backend itself is unchanged.

## 0.1.0

- First version: a Deep Agents sandbox backend on kosa8 Cloud.
