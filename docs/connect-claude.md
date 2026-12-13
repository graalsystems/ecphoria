# Connecting Claude to Ecphoria

Ecphoria gives Claude **persistent, self-hosted memory**. There are three ways to wire them
together. They're listed best-first — and honestly, including current limitations.

> When `gateway.auth_enabled = true`, every path below needs `Authorization: Bearer <token>`
> (an API key or a JWT). With a tenant-scoped JWT, Claude only ever sees that tenant's data.

---

## 1. REST + Claude tool-use  ✅ recommended (works today, ~5 minutes)

Define Anthropic tools that call Ecphoria's REST API. This is the most robust path and needs no
proxy. A complete working example lives in [`examples/claude-agent/`](../examples/claude-agent/).

```python
import anthropic, httpx

ECPHORIA = "http://localhost:8432"
client = anthropic.Anthropic()

tools = [
    {
        "name": "remember",
        "description": "Remember a fact about the user for future conversations.",
        "input_schema": {
            "type": "object",
            "properties": {
                "text": {"type": "string"},
                "user_id": {"type": "string"},
            },
            "required": ["text", "user_id"],
        },
    },
    {
        "name": "recall",
        "description": "Search what we remember about the user.",
        "input_schema": {
            "type": "object",
            "properties": {
                "query": {"type": "string"},
                "user_id": {"type": "string"},
            },
            "required": ["query", "user_id"],
        },
    },
]

def run_tool(name, args):
    if name == "remember":
        return httpx.post(f"{ECPHORIA}/api/v1/memories", json={
            "content": args["text"], "user_id": args["user_id"]}).json()
    if name == "recall":
        return httpx.post(f"{ECPHORIA}/api/v1/memories/search", json={
            "query": args["query"], "user_id": args["user_id"]}).json()

# Standard Anthropic tool-use loop: call client.messages.create(model=..., tools=tools, ...),
# execute any tool_use blocks via run_tool(), feed results back as tool_result. Done.
```

Bi-temporal bonus: `GET /api/v1/memories/{id}/history` shows every superseded version of a
memory — "what did we believe, and when".

---

## 2. MCP  ✅ Streamable HTTP — Claude Code, OpenCode and Claude Desktop all connect natively

Ecphoria exposes an MCP **Streamable HTTP** endpoint at `/mcp`: `POST` for JSON-RPC 2.0
(`initialize` — which returns an `Mcp-Session-Id` header — `tools/list`, `tools/call`,
`resources/list`, `prompts/list`) and `GET` for the server→client SSE stream. It advertises **25
tools** — memory (`add_memory`, `search_memory`, `get_memories`, `memory_history`, `delete_memory`,
`remember`), graph (`link_memory`, `graph_neighbors`) + analytics (`graph_centrality`, `graph_path`,
`graph_communities`), cognition (`memory_provenance`, `memory_feedback`, `list_contradictions`), and
`query` (incl. `SELECT … FROM memories`) / ingest / state / session / embed. Call `tools/list` for
the current set.

**Claude Code** — the `--transport http` flag is required; the CLI defaults to stdio and Ecphoria
serves MCP over HTTP:
```bash
claude mcp add --transport http --scope user ecphoria http://localhost:8432/mcp \
  --header "Authorization: Bearer $ECPHORIA_API_KEY"     # only when auth is enabled
```

**OpenCode** — add an `mcp` block to `opencode.json` (globally at
`~/.config/opencode/opencode.json`, or in the project root to scope it to one repository). Note
`"type": "remote"`: `"local"` is for stdio servers launched as a subprocess, which is not how
Ecphoria is served.
```json
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "ecphoria": {
      "type": "remote",
      "url": "http://localhost:8432/mcp",
      "enabled": true,
      "headers": { "Authorization": "Bearer sk-your-key" }
    }
  }
}
```

**Claude Desktop** — it speaks MCP Streamable HTTP (HTTP GET + SSE + `Mcp-Session-Id`), which
Ecphoria now serves, so point it at the URL directly. (If your client only supports stdio MCP, the
[`mcp-remote`](https://github.com/geelen/mcp-remote) bridge —
`npx -y mcp-remote http://localhost:8432/mcp` — still works.)

> Note: Ecphoria is a stateless tool server, so the GET/SSE stream is an idle keep-alive (no
> server-initiated notifications) — sufficient for the request/response tool calls clients make.
> `resources/read` and `prompts/get` are **not** implemented: resources and prompts are enumerable
> but not fetchable, so a client that depends on reading them will not work.

**Documents with permissions over MCP.** `search_documents`, `read_document` and `context_pack` are
read-only tools that return source `url`s to cite. They honour the same per-document permissions as
the REST routes: a caller sees only unrestricted documents unless the *calling key* is a `service`
(or admin) key **and** the request carries the end user's principals in the
`X-Ecphoria-Principals` header (comma-separated, opaque strings). Any other key that sends the
header is refused (`PRINCIPALS_NOT_ALLOWED`); a document the caller may not see is reported exactly
like one that does not exist. So an MCP client that must answer *as a user* is configured with
the `service` key and a per-request header, and never with an admin key (an admin that asserts no
principals bypasses the filter). The SQL tool (`query`) cannot assert principals. Details:
[security.md](./security.md#per-document-permissions).

For the one-command setup (MCP registration plus optional session capture), see
[`ops/daily/`](../ops/daily/).

---

## 3. LLM proxy (auto-RAG)  ✅ great for chat; SSE streaming supported

Point any OpenAI client at Ecphoria and ask for a `claude-*` model. Ecphoria injects relevant
memories (scoped by the OpenAI `user` field) and forwards to Anthropic. Set `ANTHROPIC_API_KEY`
in the server's environment.

```python
from openai import OpenAI
client = OpenAI(base_url="http://localhost:8432/v1", api_key="unused")
resp = client.chat.completions.create(
    model="claude-sonnet-4-6",
    user="cust_42",                       # → memories for this user are auto-injected
    messages=[{"role": "user", "content": "what plan am I on?"}],
)
```

What works: format translation (OpenAI ↔ Anthropic), auto-RAG, semantic response cache,
**multi-turn tool-use** (`tools`/`tool_choice` translated; assistant `tool_calls` and `role:"tool"`
results are mapped to Anthropic `tool_use`/`tool_result` blocks — so agentic loops work through the
proxy), and **SSE streaming** — `stream: true` returns `text/event-stream`; Anthropic's streaming
events become OpenAI `chat.completion.chunk`s including **tool-call deltas** (id/name + streamed
argument fragments) and finish_reason, terminated by `data: [DONE]` (caching skipped while streaming).

Limitations (honest):
- Parallel tool calls stream as separate indexed `tool_calls` entries; very exotic content-block
  shapes may not all be mapped. For the highest-fidelity agentic loop, path 1 (direct Anthropic +
  REST memory tools) remains the reference.
