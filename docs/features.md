# Features in v1

Last updated 2026-12-24.

Everything a customer gets in v1, by who uses it. It says what each feature does and where it stops. The code behind each one, and what is only partly built, is in [status.md](status.md); how to set it up is in [setup.md](setup.md).

- [In Slack, for everyone](#in-slack-for-everyone)
- [What an agent can read](#what-an-agent-can-read)
- [What an agent can do](#what-an-agent-can-do)
- [Building an agent, for creators](#building-an-agent-for-creators)
- [Running it, for admins](#running-it-for-admins)
- [Security and reliability](#security-and-reliability)
- [Not in v1](#not-in-v1)
- [Built but not yet proven live](#built-but-not-yet-proven-live)

## In Slack, for everyone

Employees never open a console. They send the app a direct message, or @mention it in a channel it has been added to.

| Feature | What it does |
|---|---|
| Ask a question | The agent answers in the thread from the sources it was given, and lists them as numbered links. |
| Honest "I don't know" | When its sources don't have the answer, it says so. If it searched but used nothing, it shows what it searched. If a source couldn't be checked, it says that too. |
| Progress | While it works, the message says what it is doing, such as reading Notion. |
| Approval card | Before a change, the requester gets a card that previews it, with **Submit**, **Edit** and **Cancel**. Only the person who asked can submit it. An unanswered card reminds them after 24 hours and expires after 72 (the creator can change both; when a second person must approve, their time comes out of the same window). |
| Second approval | When an admin named somebody else who must approve, that person gets a card after the requester submits, with **Approve** and **Decline**. Nothing is changed until both have approved. A decline comes with a reason, shown to the requester. |
| Follow-up | After filing a Notion request, the agent watches it and posts in the same thread when it is done. It watches for 30 days by default. |
| Nudge | If a request hasn't moved for 3 days, the agent offers to nudge the assignee: a comment on the item and a direct message, both shown for approval first. Two nudges per request by default. |
| "Where is my request?" | Lists the asker's own requests, open ones first, with their status and links. |
| "My" questions | "My open requests" always means the person asking. The platform supplies who that is, not the AI. |
| Hand-off | People message one app. Each question goes to the right agent among those they may use, which says it took over. Nobody keeps a list. The thread stays with that agent. |
| Feedback | 👍 or 👎 on any answer. A 👎 can carry a short reason. A vote can be changed. |

## What an agent can read

A published agent answers only from what its creator gave it and an admin approved, whoever is asking. Content is read as soon as it is chosen, so a draft's test run can use it before approval.

| Source | What it reads | How fresh |
|---|---|---|
| Notion pages | A page and everything under it, including database rows | Read when chosen; then nightly, or within about 30 seconds of an edit when the Notion webhook is set up |
| Notion databases | Searches items, and lists the asker's own | Live |
| Google Drive | Docs and Slides as text, Sheets as tables: one file, a folder and everything in it, or a whole shared drive | Read when chosen; then nightly |
| Google Forms | The answers to a form it was given: the newest 50 at a time, or those since a date. Never a form it finds in a Drive folder | Live |
| Google Calendar | When the calendars it was given are free, and what is on them, up to 31 days and 50 events at a time. An event marked private shows as "a private event" | Live |

- Every page or file is checked again before it is cited. One that was deleted, moved out or unshared is left out at once.
- Other file types, such as PDFs and Word files, are skipped.
- Notion text nested more than five levels deep is not read.

## What an agent can do

Nothing is on until the creator ticks it, and an admin approves the list when the agent is published.

| Action | Needs | Approval |
|---|---|---|
| Create a Notion item | A database given to the agent | Always |
| Comment on a Notion item | A database given to the agent | By default. An admin can turn it off for comments on the requester's own request |
| Comment on a Drive file | Commenter access or higher | Always |
| Add a row to a Sheet | Editor access. The columns are fixed when the agent is published | Always |
| Create a Doc from a template | A template with `{{blanks}}`, and Content manager access to the shared drive that holds the destination folder | Always |
| Create a Slides deck from a template | The same, with a Google Slides template | Always |
| Change text on a slide | Editor access to any deck the agent can read (not a template) | Always |
| Replace a section of a Doc | Editor access and a section chosen by its heading | Always |
| Suggest edits in a Google Doc | Commenter access or higher to any Doc the agent can read (not a template). The Doc's owner accepts or rejects them | Always |
| Create a calendar event | A calendar shared with "Make changes and see all event details" | Always |
| Move a calendar event | The same. One date of a repeating event, never the whole series. Moving an event with guests also needs the agent to have its own Google Workspace account, because Google emails them | Always |
| Create a calendar event with guests | The same, and the agent's own Google Workspace account. Up to 20 guests, each shown on the card. Google emails them | Always |
| Suggest an edit to a section of a Doc (only on agents that already have it) | Commenter access or higher. The Doc's owner accepts or rejects it | By default. An admin can turn it off |

- **What was approved is what runs.** If the Doc, the text on the slide, the Sheet's columns, the template, or what the card shows of the calendar event changed after the card was sent, nothing is written and the agent says why.
- **A change happens once,** even if a server restarts or a reply is lost. When the agent can't tell whether a change landed, it says so instead of repeating it.
- Changes appear under the app's name in Notion and under the agent's Google address in Drive and Google Calendar, not under the requester's name.
- A section can hold text, tables and horizontal lines. One with an image, a chip, a page break,
  an equation or a footnote is refused.
- Suggested edits mark only the words that change, up to 10 changes on one card. They reach paragraphs, lists and table cells, not headers, footers or footnotes, and not a Doc with several tabs.
- A change to a slide replaces words inside one text box or table cell, and only words that are on that slide once. The card shows the slide's number and the text before and after. The agent doesn't add, move or delete slides, or change pictures, speaker notes and layouts.
- A form's answers can hold personal data. Its real title and that warning are on the page where an admin approves the agent. Uploaded files are listed by name, never opened.
- A card for a calendar event shows the weekday, the time and the time zone. An event can't start in the past. The agent doesn't delete events, change their title or guests, or book rooms.
- If a connection is lost after approval, the agent offers the same change again once it is back.

## Building an agent, for creators

A creator is someone an admin has given the creator role. They work in the web console, signed in with Slack.

| Feature | What it does |
|---|---|
| Drafts and versions | Changes are made on a draft. The published version stays live, and never changes, until an admin publishes the next one. An older version can be copied into a new draft. An agent has one open change at a time; copying an older version while one is open asks whether to replace it. And nobody's save overwrites someone else's: the later one is told who changed it and keeps what they typed. |
| Choose from Notion | Signs the creator in to Notion and lists what they can see, so they can't give an agent more than they have themselves. What they tick is in the draft at once, with no ID to copy. |
| Request lists | Choose a Notion list and the console works out which column is the status and who asked, asks when it can't tell, and offers to add a column that is missing. The actions a list needs are ticked on the same page. Or it creates a new list from a page and a title. |
| Choose from Google Drive | Pick files, folders, Sheets, templates and Doc sections from what has been shared with the agent's Google address. |
| Add a form | Paste the link of a Google form that is shared with the agent's Google address as Editor. The page reads the form once and shows its real title. |
| Add a calendar | Paste the address or link of a Google calendar that is shared with the agent's Google address, and tick what the agent may do there. |
| Action checklist | One tick per action, with a hint when an action needs something that hasn't been chosen. |
| Audience | Which channels the agent answers in, who may message it directly, and whether guests may use it. The page counts the people who can reach it. |
| Test cases | Questions with an expected result: cites a source, drafts a change, refuses, or hands off. A run writes nothing and costs at most $0.20. Its questions post nothing to Slack; whoever started it gets one message when it ends. |
| Feedback page | Unanswered questions, failed replies, declined approvals and 👎 reasons, without names. One click turns a question into a test case. |
| Nightly access check | If the creator agrees, checks each night that they can still see what they gave the agent. If not, the agent is paused and they are told. |

Creators see only their own agents.

## Running it, for admins

| Feature | What it does |
|---|---|
| Install | **Add to Slack** creates the organisation. The person who installs it becomes the first admin. |
| Connections | Connect Notion, Google Drive or Google Calendar with one click each, see whether they work, and reconnect. The agent can have its own Google Workspace account instead of the built-in address, for Drive and for Calendar separately. |
| Find by name | Search the workspace's people, channels and user groups by name. A private channel is shown only to people who are in it. Available through the API; no page uses it yet. |
| Roles | Add admins and creators, change roles, remove people. |
| Approval requests | When a creator submits a version, each other admin gets one direct message with a link to it. The creator is told when it is published or rejected. |
| Approve and publish | See the agent's full instructions with what was added and removed, exactly what a new version changes, who can reach it and its test results, then publish or reject. Wider access needs an explicit tick. |
| Routing | Questions are passed to the right agent automatically. Optionally choose a default agent instead, or send a channel to a particular agent. |
| Approval policy | Turn approval off for the two low-risk actions above. |
| Who else must approve | For each agent, name a person or a Slack group who must approve every change, or one kind of change, after the requester. Turning approval off doesn't skip them. |
| Usage and cost | Tokens and dollars per month by agent, team and model, with a CSV download. Never by person. |
| Budgets | Monthly limits for the organisation and each agent: a warning from 80%, and the agent stops at 100%. |
| Switches | Turn off one agent, all agents, a connector or all writes. It applies from the next step, and covers changes that were approved but haven't run. |
| Audit log | Who asked, which agent, whose access was used, what was read or changed, and who approved. |
| Health notices | Admins get one direct message when a connection breaks and one when it is back. While it is broken, changes are refused with a plain reason. |
| Shared-channel guard | If a channel is shared with another company, the agent pauses there until its owner resumes it. |

## Security and reliability

- **The agent has its own access.** It never borrows the access of the person asking.
- **Organisations are kept apart** in every table by the database itself, not only by the application.
- **Secrets are encrypted** with a separate key for each organisation, and never shown. The built-in Google connection stores no key per organisation.
- **People and pages are never identified by the AI.** Who is asking, and what an agent may reach, come from the platform.
- **The audit log holds no message text,** only references and fingerprints, and rows can't be edited.
- **Old content is deleted nightly.** Conversations go a year after the last message; tool results and feedback after 90 days. The audit log, usage records and the list of filed requests (title, link and status) are kept.
- **Work survives restarts.** Approvals and follow-ups can wait for days, through restarts and releases.
- **Uninstalling stops everything.** The app's Slack access is deleted and pending work is cancelled; reinstalling brings the agents back.

## Not in v1

- Microsoft Teams, Telegram, email or web chat
- Jira, Confluence, ServiceNow or custom connectors
- PDFs and Office files as sources
- Approval in more than two steps, or by the requester's own manager, looked up automatically
- Agents that run on a schedule or start by themselves
- Agents built by every employee
- Exporting the audit log, or changing how long data is kept, from the console
- Running it on the customer's own servers

## Built but not yet proven live

These pass automated tests but have not been used with the real services:

- Pausing in a channel shared with another company
- Installing into a new workspace, uninstalling and reinstalling
- Two organisations side by side on one deployment
- The agent as its own Google user in the customer's Workspace, instead of the built-in address
- A second agent answering while the first is unavailable, and the front door handing a question to a specialist
