Lists and edits the conversation context that every request sends you. The harness keeps the edited context durably and sends it from the next request on.

Call with no edits to list the entries. Each line shows an entry's index, role, content blocks (with tool names and tool_use ids) and an estimated token count. The listing and each successful edit cost context too.

An edit with `from` and `to` (inclusive) replaces those entries with one user entry holding `text`, or removes them when `text` is absent. An edit with `tool_use_id` and `text` replaces that tool result's content with `text`. Removed content is gone for good.

Edits in one call apply together, use the indices of the context before the call, and must not overlap. Every tool_use stays with its tool_result, the latest exchange stays, and compaction blocks, tool changes and effort updates stay. A rejected call changes nothing and says why.

The prompt cache restarts at the first edited entry. Old tool results are not cleared automatically while this tool is available, and the conversation still compacts automatically near the context window's limit.
