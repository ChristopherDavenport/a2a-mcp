# Changelog

All user-visible changes to this library. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project
uses [Semantic Versioning](https://semver.org/); before v1.0.0 minor
versions may break the API.

## v0.0.10 - 2027-01-02

- Fixed: a decision of `Options.Approve` whose send failed is no longer said not to have been sent, with the task still waiting, when the message may have reached the agent. That is now said only where no connection was made for any send of it. Of any other failed send it is said that the decision may have arrived and that the task still waited when it was read; where the task cannot be read, that it is not known whether the agent took it, or, with no connection made, that it could not be sent.
- Fixed: the first event of a stream taken up again is no longer put over what was heard of the task since the stream was asked for: it is the task as stored then. It withdrew a question `Options.Approve` was being asked and put it again with nothing changed, and after the decisions of two calls one after the other it could ask about the first once more, and that question stood. Such an event is now dropped, and the task read at once.
- Fixed: a decision of `Options.Approve` is sent only when the task, read just before, lists the calls decided, each as it was shown, and the same before it is sent again. A reading that repeats the wait decided last changes nothing of what the set holds, so a question about an older one, brought by an event of a stream that came late, stood through that read, and the yes given to it was sent to the agent a second time.

## v0.0.9 - 2027-01-02

- Fixed: a decision of `Options.Approve` is no longer sent for a call that changed while the function was asked. A wait that came again with other arguments under the same status message (or under none, in the same words) left the question standing, and the yes given for the arguments shown was applied to the others. The question is now withdrawn and asked anew, and the task is read once more before a decision is sent, and again before it is sent again: after a send that failed nothing more goes out until a read has succeeded and shows the call unchanged. It was sent again though the task could not be read.
- Fixed: arguments of a call that an agent sends as anything but a string are given to `Options.Approve` as their JSON. They were left out, and the call was decided without them.
- Changed: a wait for the same calls, sent again in a new message while `Options.Approve` is asked, is the same question: it is not withdrawn and asked again.
- Changed: where the task cannot be read, a decision that is given up is said to be not sent, not known to have been taken, or refused. It was said that the task still waits.

## v0.0.8 - 2026-12-31

- Fixed: an answer of an agent that was made before a question and arrived after the stream had brought the question no longer puts "working" over it. The question to the person was withdrawn and, where the stream stayed open, nothing brought it back, so the task waited for ever. An answer to a request (a read, a cancel, a message or a decision) is now dropped when what is known of the task changed since the request began, unless it says that the task has ended.

## v0.0.7 - 2026-12-31

- Fixed: `agent_create` and `agent_close` are barriers for a client that reads it (agenttool's `mcpclient`): in one batch of calls, an `agent_send` after the create no longer runs beside it and finds no agent.
- Fixed: `agents` and `agent_read` claim that a call may be run again, so one cut off is run again and not left as "outcome unknown".
- Changed: a send whose answer follows says, on a line of its own, not to wait for it with `agent_read`, and `wait` says the same: a model waited, got the answer, and got it again when it followed. The line `The answer follows when the task ends or waits.` is as before and stays: a client may read it.

## v0.0.6 - 2026-12-30

- Added: agents a client makes: with `Options.Maker` a set has the tools `agent_create` and `agent_close`. The harness starts and ends an agent (`Maker`, `Made`); names, contexts and tasks of the caller's, limits and the close are the package's. Without a `Maker` the tools are as before.
- Added: `Options.Keep` and `Agents.Restore`: a harness keeps the agents its caller made and gives them back after a restart, without their tasks of before. `Agents.Close` ends every agent made.
- Added: `Entry.Given`: an agent that the harness gives its caller through `Agents.Restore`, and that the caller did not make. The list says so, it does not count against `Options.MaxMade`, and `agent_close` refuses it.
- Added: `Limit` and `Options.Limits`: how many messages are worked on at once, in one set or several. A task that waits for its caller is not counted.
- Added: `kinds` in the command's config: programs of this machine that `agent_create` starts, one for each agent, with a port, a token and a directory of its own; `max_agents`, `max_working` and `state_dir` beside it. A config needs `agents` or `kinds`.
- Added: `wait` of `agent_read`: the answer comes when the task ends or asks something, or after `Options.Wait`, for a client that takes no MCP tasks.
- Added: every event names the MCP task it belongs to, in `_meta` under `io.modelcontextprotocol/related-task`.
- Changed: `Options.PollInterval` also sets how often the events are polled, which was every second. Unset it still is.
- Added: the package `command`: `Load` makes the set of the command's config file for a Go harness, with the harness's own `Options`, so that it can approve for the agents of its `kinds`.
- Fixed: a task looked for again whose agent came back between a read that failed and the subscribe stayed "not read yet" for as long as the agent's stream was silent. It is read first.

## v0.0.5 - 2026-12-29

- Dependencies: agenttool, agenttool/mcpclient and agenttool/mcpserver
  v0.0.52, up from v0.0.51; openresponses v0.0.28, up from v0.0.26.

## v0.0.4 - 2026-12-28

- Added: an MCP task says what it is about, for a client that lists tasks with agenttool's `mcpclient` (`AboutOf`), under `io.github.christopherdavenport.agenttool/about` in `_meta` for any: the agent's name and the first line of what was sent. A task found again after a restart does not say it.
- Changed: an MCP task's status message says where the work is: the last thing the agent said while working, progress and artifacts too, quoted, and how long ago, by the agent's own time when it gives one; or that it waits for an approval. It was the agent's name and the A2A ids, which are in the task's own id and in the first result.
- Added: a result says beside its text which agent the call reached, for a client that keeps a record of its calls: `Reached`, `{url, task, context, relation}` under the namespace `a2a-mcp:reached`, in `_meta`, where no model reads it. Each `agent_send` the agent took has one, with the call's MCP task too. One that was not sent, or not known to be taken, has none. A Go host with agenttool's `mcpclient` asks for it with `WithRecords(a2amcp.ReachedNS)`, or gets none.
- Added: the same record says that a cancel was taken, with `cancel` `sent`: that of `agent_cancel`, and that of an MCP task its client cancelled. The second needs agenttool v0.0.51 on both sides.
- Added: the record beside an agent's words carries the `origins` the agent gave with them, a message's or an artifact's `agentturn.origin` as it came: with a result, the end of an MCP task, `agent_read`, and an event, in its `_meta`. They say where on the agent's own record the words were written, for the client's. Nothing here reads them, and no text or event data has one.
- Added: every event and every `agent_read` has the record, with the `url`, `task` and `context` of the agent whose words it gives, and without `origins` for an agent that gave none, as one elsewhere gives none. So has an agent's refusal of an `agent_send`, an `agent_read` or an `agent_cancel`, with the `url` and no `relation`, and with the `task` when it is known to be that agent's and not only the model's word.
- Added: `WithMessageMetadata`, an option of `Agents.Add`: a function of the harness's whose metadata goes with each message to that agent.
- Fixed: an agent forgotten with `Agents.Forget` is let go, with its client and what its options gave, once no call to it is under way. An MCP task that had ended held them until its time was up, 10 minutes; its result can still be read until then.
- Dependencies: agenttool, `mcpclient` and `mcpserver` v0.0.51, up from v0.0.49.

## v0.0.3 - 2026-12-27

- Added: `Options.PollInterval`: how often the server asks a client to read an open MCP task, for a harness that is near its server and wants an end sooner.
- Changed: an `a2a.artifact` event is told when the task goes on after the artifact: before the next message or whole artifact, or after a second. One the task ends or waits with is in the result alone, so an answer an agent gives as an artifact and ends with comes once.
- Changed: a completed task that agentturn marks as stopped short, or its answer as cut at the model's output limit, is said to be so in the result and by `agent_read`. It is an error when it gave no answer, and shows what the agent had got to.
- Fixed: the end of a task does not quote again, as its last words, an artifact that came as an event.
- Changed: the refusal of an empty file in `files` of `agent_send` names the file and says to send the message without it.
- Fixed: a result that leaves out the first messages an agent said, having more than 50, says how many.

## v0.0.2 - 2026-12-27

- Changed: the tools are `agents`, `agent_send`, `agent_read` and `agent_cancel`; `send`, `read` and `cancel` said nothing in a client that shows no prefix. Put the new names in allow-lists, prompts and whatever else names a tool.
- Changed: `connect.Dial` takes a URL with a path as the agent's base and reads the card from `/.well-known/agent-card.json` under it, then, where that answers 404, from the URL itself. A path that ends in `.json` is the card's own. A URL that was the card's own is still found by the second try, unless something else answers under it; one that ends in `.json` is read as before.
- Changed: an error a tool answers with names no URL, which may hold a secret: `[url]` stands for it.
- Added: `files` of `agent_send`: files sent to the agent with a message, as base64, at most 10 and 8 MiB in all.
- Added: `SplitTaskID`: the agent's name and the A2A task's id of an MCP task's id.
- Fixed: a message to a working task that nothing follows no longer waits for the task's next event, and is no longer said not to be taken, when the agent speaks A2A 0.3.
- Fixed: a message is said not to be taken only when the agent answered so. When the wait ran out, the call was cancelled or the connection failed, the result says that it is not known.
- Fixed: a call cancelled before the agent named a task has the task cancelled if it is named soon after, where it went on unknown.
- Fixed: a result that does not repeat an artifact says that its text comes in an `a2a.artifact` event, not that it came earlier: a client may read the result first.
- Fixed: a card of A2A 0.3 with a `url` and no `preferredTransport` is taken as JSON-RPC, that version's default, and no longer refused as naming no endpoint.
- Fixed: `agent_send` and `agent_cancel` are annotated as open-world, as the tools that read are, and as destructive, MCP's default.

## v0.0.1 - 2026-12-26

- Added: the package `a2amcp`: A2A agents, by name, served to any MCP client through the tools `agents`, `send`, `read` and `cancel`. Work that goes on is an MCP task, which ends when the A2A task ends or waits. What an agent says while it works, and an artifact it streams before the end, are also MCP events.
- Added: `Options.Approve`: a harness that embeds the package decides the calls an agent's task waits to be allowed (agentturn's escalated calls), and the task goes on. Nothing of an approval goes through MCP.
- Added: an MCP task is found again by its id after the server restarts, and its A2A task followed again.
- Added: the package `connect`: an agent's client and card from its URL. Requests go to the URL's origin alone, and a token over https or loopback alone.
- Added: the command `a2a-mcp`, whose `serve --config FILE` serves over stdio the agents of a JSON file. Agents that speak A2A 1.0 or 0.3 work, over JSON-RPC or HTTP+JSON.
