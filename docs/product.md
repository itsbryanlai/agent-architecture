# Product

Status: draft · Last updated 2026-11-21 · What is built today: [status.md](status.md). Items in the v1 scope that are not in the code yet (admin-adjustable risk classes and the console's connectors page) are marked `target` there.

## One-line pitch

Agents that do real work inside your company: they file tickets, submit requests, and follow up over days. They live in Slack, and each one can only reach the access its creator granted it and the tools of connected systems an admin allowed it, and ask only the agents an admin approved.

## What we are building

There are three product shapes in this space. **v1 is shape 2 with a shape-1 front door**, and the architecture is designed for shape 3 from day one.

| Shape | What it is | Comparable products | Where it sits |
|---|---|---|---|
| 1. Company assistant | One bot that knows everything *you* can access | Glean, ChatGPT Enterprise, Gemini Enterprise, Copilot | v1 front door; broadened on the roadmap |
| 2. Agent builder | Approved creators build specialist agents (HR helper, IT helpdesk, Sales assistant) | Copilot Studio, custom GPTs, Slack agents | **v1 core** |
| 3. Agents that do work | Agents that take actions, wait for approvals and events, and follow up over days | Moveworks, ServiceNow AI | Architecture target; v1 ships one write action to prove it |

**Why shape 3 is the differentiator.** Answering questions is quickly becoming a commodity. What's hard is doing things reliably: an action that must not run twice, an approval that comes back three days later, a follow-up that has to fire even after a deploy. Durable execution on Temporal is built for this, and it's the thing competitors find hardest to copy.

## Users

### 1. Employee (around 95% of users)
- Never opens a dashboard. For them the product is a Slack bot.
- Needs: correct answers with sources, actions that need one click and no form filling, follow-ups that actually come.

### 2. Agent creator (approved only)
- Typically a team lead or ops person in HR, IT, Sales ops, or Finance. An admin has to grant them the creator role.
- Configures: name, instructions, **access grants** (which knowledge scopes the agent may use; with the Notion picker configured, only objects the creator's own Notion account can see; the nightly re-check, suspension if they lose access, and the notification are built, D-40), **actions** (every service and action is opt-in per agent: nothing is on until the creator ticks it, for Notion, Google Drive, Google Calendar and the tools an admin allowed of a connected system, and for every later connector the same way, and the admin approves the selection at publish, D-52), approval policy, and the **audience** (which channels and groups can reach it).
- Is accountable for the audience: when deploying, they confirm who will be able to see what the agent can access.
- Needs: a way to test before publishing, and a list of unanswered or failed questions after launch so they know what to fix. When something often goes wrong, or twice as often as they were last told, a Slack message says so, at most once a week, unless an admin switched it off; the agent's Feedback page lists everything that often goes wrong, with examples (D-63).

### 3. Tenant admin (IT/security)
- Decides whether we get bought at all.
- Controls: which connectors are installed and the credentials they use, who can be a creator, approval of agents before they're published or given more access, allowed models, which actions may ever run without approval, whether the weekly message about what to fix is sent, data retention.
- Needs: an audit log (who asked, which agent, which identity was used, what was read or changed, who approved), cost per team, and the ability to turn everything off immediately (a kill switch).

## Core journeys (v1)

1. **First contact.** The employee DMs the app or @mentions it in a channel. The built-in assistant passes the question to the right agent, so nobody keeps a list and nobody has to choose a default agent (an organisation may still set one, or give a channel its own agent). There's no setup: the agent already has the access its creator granted.
2. **Ask.** The agent answers from the sources it was granted and cites each one. Questions about the employee's own records ("my open requests", "my PTO balance") are answered where they are asked. The platform fills in who is asking, so "my" always means the asker. Answering in a channel is safe because the creator has confirmed that the channel's members may see what the agent can reach.
3. **Act.** The agent drafts the action (for example "Add to IT requests in Notion: laptop battery swelling, priority high") and shows it as a Slack card with *Submit*, *Edit*, and *Cancel* (no *Edit* for a system the customer connected itself). The requesting user approves it, and then a second person, or a full member of a Slack group other than the requester, where an admin chose one. The action runs exactly once; in a system the customer connected itself it is sent at most once.
4. **Follow up.** The agent keeps watching the request. Days later it posts in the same thread: "Your request was marked Done. Anything else?" Or: "No movement in 3 days. Want me to nudge the assignee?"
5. **Route.** The front-door assistant hands each question to the right agent among those the asker may use, saying which agent took over, and says what they can help with when none fits. It answers nothing about the company itself. A thread stays with the agent it was handed to. (A front door an organisation defines itself may answer general questions.)

## Product principles

- **Meet people in Slack.** Never send an employee to a portal to finish something.
- **Agents have their own access, and someone answers for it.** The creator grants access (never more than they have themselves: enforced for Notion by the picker once it is configured; the nightly re-check, suspension and notification are built, D-40) and decides who can reach the agent. The admin approves. Where an agent may ask another agent, it also uses answers from access its own creator may not have; an admin approves which agents it may ask.
- **Ask before changing anything.** Write actions need approval by default. Only admins can relax that, and only for each action separately. A change an agent proposes in work it started by itself always needs the approval of somebody an admin named, and once another agent answered, every change in that turn or run needs approval.
- **Always show sources and identity.** Every answer is cited. Every action says whose account it used.
- **Every agent has an owner.** Like a Slack channel, an agent has a named owner who answers for it.
- **Durable by default.** An approval or follow-up survives restarts, deploys, and outages.

## v1 scope

- Slack only (one Slack app installed per workspace, which is one tenant).
- A front-door assistant plus agents built by approved creators.
- Read connectors: Notion and Google Drive (knowledge), Google Calendar (free times and events), the text of the slides of a deck, and the answers of the Google Forms an agent was given (all read live).
- Systems a customer connects itself (MCP servers): an admin chooses which of a system's tools agents may be given; a read runs at once, a change always asks. Built, and off until the deployment turns it on.
- Google Drive connects with one admin click (the organisation's own built-in Google address, shared files with it), or, for a Workspace customer who needs a real user, as the agent's own Google account: the customer creates the user, their Workspace admin allows our app, and an admin signs in once as that user on Settings (D-53). Google Calendar connects the same two ways, each with its own click or sign-in.
- **Write actions in Notion, Google Drive and Google Calendar, with approval (an admin may turn it off for a comment on the requester's own item and for a suggested edit to a section, unless a second person or a Slack group must approve; suggested edits anywhere in a Doc always ask, and so does every change after another agent answered in the same turn or run and every change in work an agent started by itself):** add an item to a Notion database (such as a request tracker) or comment on one, followed by durable follow-up until its status reaches done; and in Google Drive, comment on a file, append a row to a granted Sheet, create a Doc or a Slides deck from a template, change one text on a slide, replace a marked section of a granted Doc, suggest an edit to one for its owner to accept or reject, or suggest edits anywhere in a Google Doc the agent reads (D-62). In Google Calendar, create and move events, and invite guests where Calendar is connected as the agent's own Google account. In a system the customer connected itself, the changing tools an admin allowed, always with approval and sent at most once.
- Work an agent does by itself, on a schedule or when something happens (a new or changed item in a Notion list, a form answer, a new file in a Drive folder): it posts one message, or nothing, and may propose a change only where an admin named who approves it. Built, and off until the deployment turns it on.
- Agents that ask another agent while they work: the asked agent looks things up with its own access and changes nothing. Built, and off until the deployment turns it on.
- Admin console: connectors, creator roles, approval policy, audit log, usage and cost.
- Multi-tenant SaaS.

### Out of scope for v1
- Confluence and Jira (not planned).
- Microsoft Teams, Telegram, web chat.
- Self-serve agent creation for every employee.
- Customer-hosted (self-hosted) deployment.

## Roadmap

| Phase | Theme | Items |
|---|---|---|
| v1 | Prove agents can do work | See v1 scope above |
| v2 | More actions, more systems | More write connectors, Google services first (Calendar, Slides and Forms, built), then MCP-based custom connectors (built, off by default), each opt-in per agent (D-52); approvals by other people (manager approves an employee's request; built: an admin names a person or a Slack group per agent or action); multi-step actions that are undone if a later step fails (sagas); MCP-based custom connectors added by tenant admins (priority: Google services and MCP); **connector health**: failures sorted by cause, writes paused automatically on a broken connector, failure reports to the admin |
| v3 | Proactive agents | Scheduled agents ("every Monday, summarize open P1s"; built, off by default); agents triggered by events (a new or changed Notion item, a form answer, a new file in a Drive folder: built, off by default; a new row in a Sheet is not); agents that hand work to each other (built, off by default: one agent asks another, which only looks things up); **connector self-repair**: a sandboxed coding agent proposes fixes for connector failures, and a human approves before deploy |
| v4 | Broader assistant | Front door grows into a full company assistant (shape 1) across all connected sources |
| Later | Reach and deployment | Microsoft Teams, web portal, Telegram if a market needs it; self-serve agent creation with guardrails; dedicated or customer-hosted cells for regulated tenants; automatic deployment of connector fixes for low-risk changes once the track record supports it |
