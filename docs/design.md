# Design

a2a-mcp lets any MCP client use A2A agents. It is an ordinary MCP server:
nothing in it needs help from one harness.

## One server for all agents

The agents are named, and every tool takes the name. Adding or forgetting an
agent while the server runs therefore changes no tool. An agent is its card
and its address, and needs no extension of A2A: what a card does not declare
is not used.

What an agent says, its card included, is data. Every result begins with one
line in the server's own words, naming the agent, the task, its state and the
context, and the agent's words are on lines marked `  | `.

## A URL is one agent's address

The command and `connect` take an agent's URL from whoever configures it; the
card at that URL is the agent's own words. So requests go to the URL's origin
alone, whatever the card or a redirect says: else an agent could have the
user's messages posted to any host, this machine's own ports among them. A
token goes over http only to loopback.

## One server for one caller

Whoever connects to a server shares its tasks and events. MCP names no caller,
so callers are kept apart only where each has a connection of its own: a
harness gives each caller its own `Agents` set. There are no session keys.

## An agent a caller makes

Making an agent is three things: starting something that speaks A2A, which only the
harness knows how to do; deciding whether this caller may, which is the harness's
as well; and everything between, which every harness would write again. The last is
here: names, what a name means once it was closed, which contexts and tasks are the
caller's, a message to an agent that is still being made, how many may work, and a
close that does not lose work unasked. So `Maker` is one function that starts an
agent and a description of its arguments, and `Made` says how it ends. The command's
`kinds` are a `Maker` like any other, and have nothing a harness could not: package
`command` reads the config, and the command is one caller of it. So a harness that
wants to approve for such agents loads the file itself, and MCP carries no approval.

There is one server either way. The two tools are there from the start or not at
all, and an agent made later changes no tool, as one added does not.

The set does not write anything down. `Keep` tells the harness what to, and
`Restore` takes it back; a restored agent is made when it is first sent to, so a
restart starts nothing by itself. A call about a task starts none either: an agent
that is not there has no task that is known here, and what a caller wants of one from
before a restart it gets by going on in its context.

An agent that was made and cannot be had, as when it could not be kept, is ended
while its name is still held. A message that waited for it would else have it made
again under a create that then takes the name away, and nobody would end that one.

A name closed and used again is another agent. A context or task of the first is
refused before the second is asked, in words that do not say whether it was there:
the id may be from anywhere, and an agent that keeps its contexts across a restart
would take it.

The maker's functions are called with nothing locked, since a harness that ends an
agent may well ask the set about another. A close that the harness refuses leaves
the agent there, as when its work could not be brought back yet.

A task that waits for its caller holds no place in a `Limit`. The limit bounds
work, and a caller that never answers would otherwise be refused new work for good.

What the caller writes for an agent, its instructions, goes before the first message
of a context, for a program that has no other way to be told. A harness that builds
the agent itself puts them where they belong and gives no `Preface`.

## A follow and its MCP task

A follow is one stretch of one A2A task's work, from a message until the task
ends or waits for something. It is the MCP task of the `agent_send` that began it,
which ends with the answer or the question. A task that asks and is answered
so has several follows, one after another.

No follow runs for ever without a bound or a way to end it: the agent no
longer knows the task, reads fail for `Options.LostAfter`, the agent is
forgotten, closed or has died, or an answer is not taken within `Options.Wait`.

## The id

An MCP task's id is the agent's name, the A2A task's id and a part of the
follow's own, each path-escaped and joined by `/`. A server started since reads
it back and follows the task again, so the form is not to change. The last part
is there because one A2A task has several follows; the id of an earlier one
shows the work as it is now. A model and an event see the A2A id alone.

A find that cannot reach the agent gives a follow that goes on looking, never
an error: a harness may take an error as the loss of the task.

## Approvals are a function, not MCP

A permission is not MCP's to carry. A model must not be able to give one, and
a harness that can decide holds both ends in process already, so nothing has
to cross a protocol. It gives `Options.Approve`, which is asked about each call
a task waits on; its answer goes to the agent over A2A. To a model, and to
every MCP client, the task only waits or works: no question, no `_meta`, no
event and no tool is about an approval.

A decision is for the call as it was shown. An agent's decision message names the
call alone, so a wait that comes again for the same call with other arguments
would take a yes given for the old ones. The question is then withdrawn and asked
anew, and the task is read once more before anything is sent, for a change the
stream has not told. A read that fails, or that something heard since it began
overtakes, is not that read; and after a send that failed, nothing goes out again
before one. The same calls waited for again, unchanged, are the same
question, and a decision on them stands. What the agent does with a decision
that crosses a change on the way is its own.

## A task says what it is and where it is

A client that lists its MCP tasks shows a line for each. The ids are in the MCP
task's id and in the first result, and tell whoever reads a list nothing. So a
task says two things in their place. What it is, fixed (agenttool's `TaskAbout`):
the agent's name and the first line of what was sent. And where it is, its status
message: the last thing the agent said, progress included, quoted, with how long
ago that was. The age moves in steps, since a client may take a new message for
news. It is counted from the time the agent gives with its status; words with no
time that were there when the task was first read are given without an age. A
follow found again after a restart sent nothing, so it does not say what the task
is about. The client has its call, which does.

## Whom a call reached is beside the result

A harness that records its calls wants to know which agent one reached, and
the text is for a model. So the result of a message an agent took carries a
record in `_meta`: the endpoint, the task and the context, in A2A's own terms,
under a namespace of this module's. The server knows no session format, and what
a client makes of the record is the client's. A message to a task already
working has one too: it is a call of its own. A message refused, or of which
nobody knows whether it was taken, reached no one as far as the record can say.
The words a refusal quotes are the agent's all the same, so its record says whose
they are, and names no work.
A client that keeps records asks for the namespace of this server alone
(`mcpclient.WithRecords(a2amcp.ReachedNS)`), since any server could send one.

The endpoint is the one the client was made for. A card may list several, and
an agent writes its own card.

An agent may say, with its words, where on its own record they were written.
That is passed on beside them and read by nobody here: it goes in the record or
an event's `_meta`, never in a text or an event's data, both of which a model
reads. It is an agent's word, and what it is worth is the client's to decide.

The other way, a harness may have something to tell an agent it made: a function
it gives with the agent adds metadata to each message. The function is given the
message and not the client's call, whose context stops at MCP.

A call given up before the agent named a task has its task cancelled once it
is named, and nothing says so: the call is over, and no result carries it.

## A client without MCP tasks

Most have none. Such a one learns that work ended by asking, and a model that asks
in a loop spends a turn on each. So `agent_read` can wait, for as long as the server
holds any call.

## It reads before it subscribes

After a message's own stream, a follow reads the task and only then takes its
stream up again. An agent that speaks A2A 0.3 (a2a-go v0.3.15) begins a
resubscribe with no snapshot of the task, so what changed while nothing was
connected would stay unseen until the agent next said something.

For the same reason a message to a task at work is not sent as a stream: such
an agent takes it and is silent. The reply says it was taken, and the follow
begins from it.

## An answer to a request may be old

A follow learns of its task from a stream, which says things in their order, and
from answers to requests: a read, a cancel, a message. An answer made before a
question and received after the stream brought it would put "working" over the
question, and a stream that stays open says nothing more. So an answer is taken
only when what is known of the task has not changed since its request began: a
reading that repeats it changes nothing. Otherwise nobody can say which is newer,
and the answer is dropped; a follow with no stream reads again. A task said to
have ended is older than nothing and is always taken. The agent's status
timestamps are not used: it need not give any.

The first event of a stream taken up again is such an answer: the task as it was
stored when the stream was asked for. It is taken by the same rule. One that is
dropped may all the same have been the newer, and the stream need say no more,
so the follow leaves the stream and reads.

## An error names no URL

A configured URL may hold a secret, and a redirect names another's address. What
a tool says of an error therefore has `[url]` where a URL stood, in the agent's
own words too, which may repeat the request's.
