# Changelog

All user-visible changes to this library. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project
uses [Semantic Versioning](https://semver.org/); before v1.0.0 minor
versions may break the API.

## v0.0.1 - 2026-12-26

- Added: the package `a2amcp`: A2A agents, by name, served to any MCP client through the tools `agents`, `send`, `read` and `cancel`. Work that goes on is an MCP task, which ends when the A2A task ends or waits. What an agent says while it works, and an artifact it streams before the end, are also MCP events.
- Added: `Options.Approve`: a harness that embeds the package decides the calls an agent's task waits to be allowed (agentturn's escalated calls), and the task goes on. Nothing of an approval goes through MCP.
- Added: an MCP task is found again by its id after the server restarts, and its A2A task followed again.
- Added: the package `connect`: an agent's client and card from its URL. Requests go to the URL's origin alone, and a token over https or loopback alone.
- Added: the command `a2a-mcp`, whose `serve --config FILE` serves over stdio the agents of a JSON file. Agents that speak A2A 1.0 or 0.3 work, over JSON-RPC or HTTP+JSON.
