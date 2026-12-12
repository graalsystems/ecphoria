//! MCP tool handlers — executable tools exposed via MCP.

/// List available MCP tools with their JSON Schema input definitions.
pub fn list_tools() -> Vec<McpTool> {
    vec![
        McpTool {
            name: "query".into(),
            description: "Execute a read-only SQL query against Ecphoria's episodic memory (DuckDB). Returns rows as JSON.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "sql": {
                        "type": "string",
                        "description": "SQL SELECT query to execute against the episodic table. Only read-only queries are allowed."
                    }
                },
                "required": ["sql"]
            }),
        },
        McpTool {
            name: "ingest".into(),
            description: "Ingest events into episodic memory. Events are automatically embedded if an embedding provider is configured.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "source": {
                        "type": "string",
                        "description": "Source identifier for the events (e.g. 'my-app', 'support-bot')"
                    },
                    "events": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "event_type": {
                                    "type": "string",
                                    "description": "Type of event (e.g. 'user.signup', 'order.placed')"
                                }
                            }
                        },
                        "description": "Array of event objects to ingest. Each event should have at least an event_type field."
                    }
                },
                "required": ["source", "events"]
            }),
        },
        McpTool {
            name: "search".into(),
            description: "Semantic similarity search across stored knowledge. Provide text to find the most relevant entries by meaning.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "text": {
                        "type": "string",
                        "description": "Natural language text to search for semantically similar entries"
                    },
                    "k": {
                        "type": "integer",
                        "description": "Number of results to return (default: 5)",
                        "default": 5
                    }
                },
                "required": ["text"]
            }),
        },
        McpTool {
            name: "get_state".into(),
            description: "Get the current value of an agent's state key. Returns the value, version, and metadata.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "agent_id": {
                        "type": "string",
                        "description": "The agent identifier"
                    },
                    "key": {
                        "type": "string",
                        "description": "The state key to retrieve"
                    }
                },
                "required": ["agent_id", "key"]
            }),
        },
        McpTool {
            name: "set_state".into(),
            description: "Set an agent's state key to a new value. Returns the new version number.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "agent_id": {
                        "type": "string",
                        "description": "The agent identifier"
                    },
                    "key": {
                        "type": "string",
                        "description": "The state key to set"
                    },
                    "value": {
                        "description": "The value to store (any JSON value)"
                    }
                },
                "required": ["agent_id", "key", "value"]
            }),
        },
        McpTool {
            name: "embed".into(),
            description: "Compute vector embeddings for the given text using the configured embedding provider (Ollama or OpenAI).".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "text": {
                        "type": "string",
                        "description": "Text to compute embeddings for"
                    }
                },
                "required": ["text"]
            }),
        },
        McpTool {
            name: "start_session".into(),
            description: "Start a new conversation session for an agent. Events can be associated with the session via session_id.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "session_id": {
                        "type": "string",
                        "description": "Unique session identifier"
                    },
                    "agent_id": {
                        "type": "string",
                        "description": "The agent this session belongs to"
                    },
                    "parent_session_id": {
                        "type": "string",
                        "description": "Optional parent session ID for nested conversations"
                    }
                },
                "required": ["session_id", "agent_id"]
            }),
        },
        McpTool {
            name: "end_session".into(),
            description: "End an active conversation session, optionally providing a summary.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "session_id": {
                        "type": "string",
                        "description": "The session to end"
                    },
                    "summary": {
                        "type": "string",
                        "description": "Optional summary of the conversation session"
                    }
                },
                "required": ["session_id"]
            }),
        },
        McpTool {
            name: "recall_session".into(),
            description: "Recall all events from a conversation session, ordered chronologically.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "session_id": {
                        "type": "string",
                        "description": "The session to recall"
                    }
                },
                "required": ["session_id"]
            }),
        },
        McpTool {
            name: "add_memory".into(),
            description: "Remember a fact about a user/agent. Deduplicates similar memories and, when a 'subject' is given, supersedes any older conflicting memory (bi-temporal). Scope it with user_id/agent_id/session_id.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "content": {"type": "string", "description": "The fact/statement to remember"},
                    "subject": {"type": "string", "description": "Optional stable key the memory is about (e.g. 'favorite_color') — enables contradiction resolution"},
                    "user_id": {"type": "string", "description": "Scope the memory to a user"},
                    "agent_id": {"type": "string", "description": "Scope the memory to an agent"},
                    "session_id": {"type": "string", "description": "Scope the memory to a session"},
                    "importance": {"type": "number", "description": "Optional importance 0.0–1.0"},
                    "project": {"type": "string", "description": "Project this memory belongs to. Facts with the same subject in different projects are distinct, and a later search can narrow to one project."}
                },
                "required": ["content"]
            }),
        },
        McpTool {
            name: "search_memory".into(),
            description: "Search a user's/agent's memories by meaning (semantic when embeddings are configured, otherwise by importance/recency).".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "What to recall"},
                    "user_id": {"type": "string"},
                    "agent_id": {"type": "string"},
                    "session_id": {"type": "string"},
                    "k": {"type": "integer", "description": "Number of results (default 5)"},
                    "project": {"type": "string", "description": "Restrict to one project. Omit to search every project at once, ranked together."},
                    "min_similarity": {"type": "number", "description": "Optional floor on vector similarity. A weak separator: answered questions score around 0.70, unanswerable ones around 0.60, and the distributions overlap — prefer reading each result's `similarity` and content over relying on this."}
                },
                "required": ["query"]
            }),
        },
        McpTool {
            name: "get_memories".into(),
            description: "List the active memories in a scope (user/agent/session), with optional filters and offset pagination. Ordered by importance then recency.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "user_id": {"type": "string"},
                    "agent_id": {"type": "string"},
                    "session_id": {"type": "string"},
                    "limit": {"type": "integer", "description": "Max memories to return (default 50)"},
                    "offset": {"type": "integer", "description": "Rows to skip for pagination (default 0)"},
                    "mem_type": {"type": "string", "description": "Filter: exact memory type (semantic|episodic|procedural)"},
                    "min_importance": {"type": "number", "description": "Filter: keep memories with importance >= this"},
                    "updated_after": {"type": "string", "description": "Filter: RFC3339 — keep memories updated at/after"},
                    "updated_before": {"type": "string", "description": "Filter: RFC3339 — keep memories updated strictly before"},
                    "metadata_key": {"type": "string", "description": "Filter: top-level metadata key (pair with metadata_value)"},
                    "metadata_value": {"type": "string", "description": "Filter: exact value for metadata_key"}
                }
            }),
        },
        McpTool {
            name: "memory_history".into(),
            description: "Get the full temporal history of a memory by id — every superseded version, oldest first.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "The memory id"}
                },
                "required": ["id"]
            }),
        },
        McpTool {
            name: "delete_memory".into(),
            description: "Delete a memory by id.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "The memory id"}
                },
                "required": ["id"]
            }),
        },
        McpTool {
            name: "update_memory".into(),
            description: "Correct an existing memory by id — only the provided fields change (content, importance, mem_type, metadata). To change what a memory is about, add a new one instead (subject is not editable).".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "The memory id"},
                    "content": {"type": "string", "description": "New content (re-embedded)"},
                    "importance": {"type": "number", "description": "New importance 0.0–1.0"},
                    "mem_type": {"type": "string", "description": "New memory type (semantic|episodic|procedural)"},
                    "metadata": {"type": "object", "description": "Replacement metadata object"}
                },
                "required": ["id"]
            }),
        },
        McpTool {
            name: "memory_scopes".into(),
            description: "List the distinct memory scopes (user/agent/session) that have memories in your tenant, with per-scope counts (most-populated first) — a directory of who/what has memory.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {}
            }),
        },
        McpTool {
            name: "remember".into(),
            description: "Remember free-form text about a user/agent. With LLM extraction enabled it distills atomic facts (deduplicated and contradiction-resolved); otherwise it stores the text as a single memory.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "text": {"type": "string", "description": "Free-form text / conversation snippet to remember"},
                    "user_id": {"type": "string"},
                    "agent_id": {"type": "string"},
                    "session_id": {"type": "string"}
                },
                "required": ["text"]
            }),
        },
        McpTool {
            name: "link_memory".into(),
            description: "Add a knowledge-graph edge (subject → relation → object) to the bi-temporal memory graph, e.g. ('Alice','works_at','Acme'). With supersede=true it closes the prior active edge for the same (subject, relation) — the functional-relation update that keeps 'Alice lives in <one city>' single-valued while preserving history.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "src": {"type": "string", "description": "Subject entity"},
                    "relation": {"type": "string", "description": "Relation/predicate (e.g. 'works_at')"},
                    "dst": {"type": "string", "description": "Object entity"},
                    "supersede": {"type": "boolean", "description": "Close the prior active (src, relation) edge first (functional relation). Default false."}
                },
                "required": ["src", "relation", "dst"]
            }),
        },
        McpTool {
            name: "graph_neighbors".into(),
            description: "Query the memory knowledge graph: return the edges around an entity. depth=1 (default) is the 1-hop neighborhood; depth>1 expands the subgraph.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "entity": {"type": "string", "description": "The entity to explore"},
                    "depth": {"type": "integer", "description": "Hops to expand (default 1)"},
                    "limit": {"type": "integer", "description": "Max edges to return (default 50)"}
                },
                "required": ["entity"]
            }),
        },
        McpTool {
            name: "memory_provenance".into(),
            description: "Explain why a memory exists: its source events and the supersession chain (what it replaced / what replaced it). The audit trail behind a distilled fact.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": { "id": {"type": "string", "description": "Memory id"} },
                "required": ["id"]
            }),
        },
        McpTool {
            name: "memory_feedback".into(),
            description: "Give feedback on a retrieved memory so ranking learns without an LLM: 'helpful' reinforces it (importance up), 'wrong'/'obsolete' retires it. Use after acting on a recalled memory.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "Memory id"},
                    "verdict": {"type": "string", "description": "helpful | wrong | obsolete"}
                },
                "required": ["id", "verdict"]
            }),
        },
        McpTool {
            name: "list_contradictions".into(),
            description: "List subjects that currently have more than one active memory (the human/agent review queue) — where the memory holds conflicting beliefs about the same key.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "user_id": {"type": "string", "description": "Optional user scope"},
                    "agent_id": {"type": "string", "description": "Optional agent scope"}
                }
            }),
        },
        McpTool {
            name: "graph_centrality".into(),
            description: "Rank the most central entities in the knowledge graph by degree + PageRank. Optional as_of (RFC3339) for a bi-temporal snapshot.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "as_of": {"type": "string", "description": "RFC3339 timestamp for a temporal snapshot"},
                    "limit": {"type": "integer", "description": "Max nodes to return"}
                }
            }),
        },
        McpTool {
            name: "graph_path".into(),
            description: "Shortest directed path between two entities in the knowledge graph. Optional as_of for a temporal snapshot.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "src": {"type": "string", "description": "Start entity"},
                    "dst": {"type": "string", "description": "End entity"},
                    "as_of": {"type": "string", "description": "RFC3339 timestamp"}
                },
                "required": ["src", "dst"]
            }),
        },
        McpTool {
            name: "graph_communities".into(),
            description: "Detect communities (connected clusters) in the knowledge graph. Optional as_of for a temporal snapshot.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": { "as_of": {"type": "string", "description": "RFC3339 timestamp"} }
            }),
        },
        McpTool {
            name: "search_documents".into(),
            description: "Search the document corpus (wiki pages, files) loaded into Ecphoria and return the best-matching SECTIONS, each with its document path, heading trail, an excerpt (at most 600 characters), the document title and the source URL. Use this first for any question a document might answer. Quote or paraphrase the excerpt and CITE the `url` of the hit so the reader can open the original. An excerpt is only a part of a section: call `read_document` with the hit's `path` (and `section`) when the excerpt is not enough to answer. Only documents the caller is allowed to see are searched; a document you cannot see is simply absent. Returns {mode, hits:[{path, section, ordinal, excerpt, score, title, url, source, container, modified_at}]}.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "What to look for, in natural language or keywords."},
                    "project": {"type": "string", "description": "The document project (corpus) to search, e.g. 'kb'."},
                    "k": {"type": "integer", "description": "Number of sections to return (default 5, at most 20).", "default": 5},
                    "filters": {
                        "type": "object",
                        "description": "Optional narrowing. Every field is optional; lists match any of their values.",
                        "properties": {
                            "sources": {"type": "array", "items": {"type": "string"}, "description": "e.g. ['confluence']"},
                            "containers": {"type": "array", "items": {"type": "string"}, "description": "e.g. a space key ['ENG']"},
                            "langs": {"type": "array", "items": {"type": "string"}, "description": "e.g. ['fr']"},
                            "labels": {"type": "array", "items": {"type": "string"}},
                            "modified_after": {"type": "string", "description": "RFC 3339 instant, inclusive."},
                            "modified_before": {"type": "string", "description": "RFC 3339 instant, exclusive."},
                            "path_prefix": {"type": "string", "description": "Only documents whose path starts with this."}
                        }
                    },
                    "principals": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Service and admin keys only: the principals (e.g. 'user:a@x.fr', 'group:<id>', 'org:all') of the person on whose behalf you search. Without it only unrestricted documents are visible. Any other key that sets it is refused."
                    }
                },
                "required": ["query", "project"]
            }),
        },
        McpTool {
            name: "read_document".into(),
            description: "Read one document, or one section of it, as Markdown, after `search_documents` found it. Pass the hit's `path` (and its `section` heading trail to read only that part). Returns {path, title, url, markdown, sections:[heading trails]}; CITE the `url`. A document that does not exist and a document the caller may not see give the same error. Use `sections` to navigate a long document, then read the section you need.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "project": {"type": "string", "description": "The document project (corpus), as given to search_documents."},
                    "path": {"type": "string", "description": "The document path from a search hit."},
                    "section": {"type": "string", "description": "Optional heading trail from a hit or from `sections`, e.g. 'Runbook > Failover'. Omit for the whole document."},
                    "filters": {
                        "type": "object",
                        "description": "Optional: sources, containers, path_prefix. A document outside them is reported as not found.",
                        "properties": {
                            "sources": {"type": "array", "items": {"type": "string"}},
                            "containers": {"type": "array", "items": {"type": "string"}},
                            "path_prefix": {"type": "string"}
                        }
                    },
                    "principals": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Service and admin keys only: the principals of the person on whose behalf you read. Without it only unrestricted documents are readable."
                    }
                },
                "required": ["project", "path"]
            }),
        },
        McpTool {
            name: "context_pack".into(),
            description: "Everything relevant to a task in ONE bounded answer: hybrid retrieval over stored memories, split into `memories` (what is true) and `incidents` (what went wrong), filtered by kind and by the files the task may touch, and cut to a token budget best-first. Use it to prime an agent before it starts work. For questions about wiki or file documents prefer `search_documents` + `read_document`, which return source URLs to cite. Only memories the caller may see are included.".into(),
            input_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "What the task is, in its own words."},
                    "project": {"type": "string", "description": "Optional: restrict to one project."},
                    "paths": {"type": "array", "items": {"type": "string"}, "description": "Files the task may touch; a memory that names paths is kept only if one matches."},
                    "kinds": {"type": "array", "items": {"type": "string"}, "description": "Keep only these memory kinds (e.g. 'decision', 'incident')."},
                    "budget_tokens": {"type": "integer", "description": "Hard ceiling on the answer in tokens (default 4000).", "default": 4000},
                    "k": {"type": "integer", "description": "Candidates retrieved before the budget cut (default 20).", "default": 20},
                    "principals": {"type": "array", "items": {"type": "string"}, "description": "Service and admin keys only: principals on whose behalf the pack is built."}
                },
                "required": ["query"]
            }),
        },
    ]
}

/// An MCP tool descriptor with JSON Schema input definition.
#[derive(Debug, Clone, serde::Serialize)]
pub struct McpTool {
    pub name: String,
    pub description: String,
    #[serde(rename = "inputSchema")]
    pub input_schema: serde_json::Value,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_tools_returns_expected_count() {
        let tools = list_tools();
        // 6 core + 3 session + 6 memory + 2 graph + 6 cognition/graph-analytics (provenance,
        // feedback, contradictions, centrality, path, communities) + 3 documents
        // (search_documents, read_document, context_pack).
        assert_eq!(tools.len(), 28);
    }

    #[test]
    fn list_tools_contains_memory_operations() {
        let tools = list_tools();
        let names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
        assert!(names.contains(&"add_memory"));
        assert!(names.contains(&"search_memory"));
        assert!(names.contains(&"get_memories"));
        assert!(names.contains(&"memory_history"));
        assert!(names.contains(&"delete_memory"));
    }

    #[test]
    fn list_tools_contains_graph_operations() {
        let tools = list_tools();
        let names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
        assert!(names.contains(&"link_memory"));
        assert!(names.contains(&"graph_neighbors"));
    }

    #[test]
    fn list_tools_contains_query() {
        let tools = list_tools();
        assert!(tools.iter().any(|t| t.name == "query"));
    }

    #[test]
    fn list_tools_contains_ingest() {
        let tools = list_tools();
        assert!(tools.iter().any(|t| t.name == "ingest"));
    }

    #[test]
    fn list_tools_contains_search() {
        let tools = list_tools();
        assert!(tools.iter().any(|t| t.name == "search"));
    }

    #[test]
    fn list_tools_contains_state_operations() {
        let tools = list_tools();
        let names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
        assert!(names.contains(&"get_state"));
        assert!(names.contains(&"set_state"));
    }

    #[test]
    fn list_tools_contains_embed() {
        let tools = list_tools();
        assert!(tools.iter().any(|t| t.name == "embed"));
    }

    #[test]
    fn tools_have_descriptions() {
        let tools = list_tools();
        for tool in &tools {
            assert!(
                !tool.description.is_empty(),
                "tool {} has empty description",
                tool.name
            );
        }
    }

    #[test]
    fn tool_serializes_to_json() {
        let tool = McpTool {
            name: "test".into(),
            description: "A test tool".into(),
            input_schema: serde_json::json!({"type": "object"}),
        };
        let json = serde_json::to_value(&tool).unwrap();
        assert_eq!(json["name"], "test");
        assert_eq!(json["description"], "A test tool");
        assert!(json["inputSchema"].is_object());
    }

    #[test]
    fn tools_have_input_schemas() {
        let tools = list_tools();
        for tool in &tools {
            assert!(
                tool.input_schema.is_object(),
                "tool {} has no inputSchema",
                tool.name
            );
            assert_eq!(
                tool.input_schema["type"], "object",
                "tool {} inputSchema must be type=object",
                tool.name
            );
        }
    }
}
