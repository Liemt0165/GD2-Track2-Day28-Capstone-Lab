"""Register preconfigured Compose keys in LiteLLM without printing credentials."""

import json
import os
import sys
from hashlib import sha256
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def call(path, api_key, payload=None):
    url = os.environ.get("LITELLM_URL", "http://litellm:4000")
    headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
    body = json.dumps(payload).encode() if payload is not None else None
    with urlopen(Request(url + path, data=body, headers=headers), timeout=15) as response:
        return json.load(response)


def register(alias, key, models, budget, mcp=False):
    master_key = os.environ["LITELLM_MASTER_KEY"]
    key_hash = sha256(key.encode()).hexdigest()
    servers = ["mcp_data", "mcp_knowledge", "mcp_actions"] if mcp else ["no-mcp-servers"]
    desired = {
        "key_alias": alias, "models": models, "max_budget": budget, "budget_duration": "1d",
    }
    permissions = {"mcp_servers": servers}
    try:
        # The master key authenticates the query even when a service exhausts its budget.
        current = call(f"/key/info?key={key_hash}", master_key)["info"]
    except HTTPError as error:
        if error.code != 404:
            raise
        call("/key/generate", master_key, {"key": key, **desired, "object_permission": permissions})
    else:
        if current.get("status") == "deleted":
            raise ValueError("A deleted key must be replaced")
        current_permissions = current.get("object_permission") or {}
        if any(current.get(field) != value for field, value in desired.items()) or (
            set(current_permissions.get("mcp_servers") or []) != set(servers)
        ):
            call("/key/update", master_key, {"key": key_hash, **desired, "object_permission": permissions})
    print(f"LiteLLM virtual key ready: {alias}")


def main():
    services = [
        ("agent-api", "LITELLM_AGENT_KEY", ["llm"], 1.0, True),
        ("research-agent", "LITELLM_RESEARCH_KEY", ["llm"], 0.5, False),
        ("pipeline", "LITELLM_PIPELINE_KEY", ["embed"], 0.1, False),
        ("mcp-knowledge", "LITELLM_KNOWLEDGE_KEY", ["embed"], 0.1, False),
    ]
    keys = [os.environ.get(env, "") for _, env, _, _, _ in services]
    master_key = os.environ.get("LITELLM_MASTER_KEY", "")
    if not all(key.startswith("sk-") for key in [master_key, *keys]) or len({master_key, *keys}) != 5:
        print("LiteLLM requires five distinct sk- keys from init-env", file=sys.stderr)
        return 1
    for (alias, _, models, budget, mcp), key in zip(services, keys, strict=True):
        try:
            register(alias, key, models, budget, mcp)
        except HTTPError as error:
            print(f"LiteLLM key setup failed for {alias} (HTTP {error.code})", file=sys.stderr)
            return 1
        except (URLError, TimeoutError, ValueError, KeyError, TypeError):
            print(f"LiteLLM key setup failed for {alias}", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
