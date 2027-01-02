# Setting up agents in your organisation

Last updated 2026-12-24.

What a customer does to get a first agent working, as v1 is today. What agents can do is in [features.md](features.md). Hosting the platform itself is a separate job, in [operations.md](operations.md).

> **Where v1 needs our help.** A customer can't finish this alone yet. Steps marked **With us** need someone who runs the platform, and creating an agent means editing a text definition. Plan to do the first setup together.

## Who you need

| Person | For |
|---|---|
| Slack admin, or anyone allowed to install apps | Installing the app. This person becomes the first admin of the console |
| Notion workspace admin | Connecting Notion, if you use it |
| Manager of the Google shared drive, or the owner of the files | Sharing with the agent, if you use Google Drive |
| Agent creator | The person who knows what the agent should answer. Can be the same person |

You also need a paid or free Slack workspace, and at least one of these:

- **Notion:** a page with the knowledge the agent should use, or a database for requests
- **Google Drive:** a folder or shared drive with the knowledge the agent should use. Creating Docs or Slides decks from a template needs a shared drive, which needs Google Workspace

## The steps

| # | Step | Who | Where |
|---|---|---|---|
| 1 | [Allow your workspace](#1-allow-your-workspace) | **With us** | |
| 2 | [Add the app to Slack](#2-add-the-app-to-slack) | Slack admin | Browser |
| 3 | [Connect Notion](#3-connect-notion) | Notion admin | Console, Notion |
| 4 | [Connect Google Drive](#4-connect-google-drive) | Console admin | Console, Drive |
| 5 | [Prepare a requests database](#5-prepare-a-requests-database) | Creator | Notion |
| 6 | [Add your creators](#6-add-your-creators) | Console admin | Console |
| 7 | [Create the agent](#7-create-the-agent) | Creator, partly **with us** | Console |
| 8 | [Test it](#8-test-it) | Creator | Console |
| 9 | [Publish it](#9-publish-it) | Console admin | Console |
| 10 | [Make it available in Slack](#10-make-it-available-in-slack) | Console admin | Console, Slack |
| 11 | [Load the knowledge](#11-load-the-knowledge) | Nobody: it starts by itself | |

Steps 3 to 5 are only for the systems you use.

### 1. Allow your workspace

**With us.** Send us your Slack workspace ID, which starts with `T`. In a browser, open Slack and look at the address: `app.slack.com/client/T…`. We add it to the list of workspaces that may install.

### 2. Add the app to Slack

1. Open `<console address>/install/slack` and click **Add to Slack**.
2. Check the workspace name at the top right, then click **Allow**.
3. Click through to the console and sign in with Slack.

You are now the first admin. Until the setup is finished, anyone who messages the app gets a reply saying it isn't set up yet.

### 3. Connect Notion

1. In the console, open **Settings** → **Notion** → **Connect Notion**.
2. Choose your workspace, then tick the pages and databases your agents will use.
3. Click **Allow access**. Settings now shows your workspace's name.

**Check each database.** Ticking a page doesn't always include a database inside it. Open the database on its own page in Notion, then **•••** → **Connections**. If the app isn't listed, add it there.

### 4. Connect Google Drive

1. In **Settings** → **Google Drive**, click **Connect Google Drive**.
2. Click **Copy address**. This is the agents' own Google address.
3. In Google Drive, share the folder with that address, or open the shared drive → **Manage members** and add it. Choose the role from this table:

| The agent should | Role on a file or folder | Role on a shared drive |
|---|---|---|
| Only answer from it | Viewer | Viewer |
| Comment, or suggest edits | Commenter | Commenter |
| Add rows to a Sheet, replace a section, or change text on a slide | Editor | Contributor |
| Read the answers of a Google Form | Editor, on the form itself | Contributor |
| Create Docs or Slides decks from a template | Shared drive only | Content manager |

Settings lists what the address can see. If your company blocks sharing outside the organisation, Google will refuse the address: talk to us first.

Anyone with the creator role can give an agent anything shared with this address. An admin still approves each agent.

### 5. Prepare a requests database

Skip this if your agent only answers questions. To file requests, the Notion database needs these columns. The names are up to you; the types are not.

| Column | Type | Used for |
|---|---|---|
| Name | Title | What was asked for |
| Status | Status | Follow-up. Decide which values mean "done" |
| Requested by | Person | Who asked |
| Agent request ID | Text | Keeps a request from being filed twice. You can hide it |
| Assignee (optional) | Person | Nudging |

People are matched by email, so everyone should use the same email in Slack and Notion.

### 6. Add your creators

Skip this if you build the agent yourself: an admin can also create agents.

In the console, open **People**, search for them by name, tick them, choose **Creator** and add them. If someone isn't found by name, use their member ID: in Slack, open their profile → **•••** → **Copy member ID**. It starts with `U`.

### 7. Create the agent

Open **Agents** and click **New agent**. Say what the agent should do; the setup assistant asks for the rest and shows a button for each step: connecting Notion or Google Drive, choosing what it reads, trying it, and turning it on. As an admin you then check everything on one page and press **Turn on**, and you can go on to step 8.

Or write it yourself. The rest of this step is for that: choose **Write the definition yourself** on that page. Where setup by conversation is turned off or paused, **New agent** opens this form at once.

1. Enter a short name such as `it-helper`: lowercase, with dashes. It can't be changed later.
2. Fill in the definition. This is a working example for an agent that only answers:

   ```yaml
   name: IT helper
   description: Answers questions about IT and the office.
   system_prompt: |
     You help employees with IT and office questions.
     Answer from the sources you are given. If they don't have the answer, say so.
   actions: []
   grants:
     notion:
       databases: []
       pages: []
   audience:
     channels: []
     dm: everyone
     guests: false
   ```

3. Click **Create draft**. The draft opens. To change the definition later, open **Advanced** at the foot of its page.

**Give it Google Drive content.** Under **Google Drive**, click **Choose from Google Drive** and pick files or folders. **Choose a template** and **Choose a section** are for those two actions; suggesting edits in a Doc needs neither, only that the agent can read the Doc. A template can be a Google Doc or a Google Slides deck.

**Give it a Google Form.** Share the form with the agent's address as Editor. Open the form for editing, copy that address, paste it under **Google Forms** and click **Add form**. The link people answer with does not work here. The agent can then read every answer to that form, and answers can hold personal data.

**Give it Notion content.** Click **Choose from Notion**, sign in, tick the pages and lists, and click **Add to this agent**. They are in the draft at once.

**A Notion list for requests.** For a list you ticked, the console works out which column is the status, who asked and what counts as finished. It asks when it can't tell, and offers to add a column that is missing. The same page has the actions the agent needs for a list, two of them ticked. No list yet? On the same page, under **Create a request list for me**, choose a page and type a title. The page has to be shared with the app in Notion (••• > Connections).

**Choose its actions.** Under **What it may do**, tick what it should be able to do and click **Save what it may do**. A yellow hint says when an action is missing something.

**Choose who can use it.** In the definition, `audience` lists the channel IDs it answers in. In Slack, open the channel's details and scroll to the bottom to copy its ID, which starts with `C`. `dm: everyone` lets every full member message it.

### 8. Test it

1. Under **Test questions**, add a few real questions with the result you expect. Include one it should refuse.
2. Click **Run tests**, wait about a minute, then reload the page.

A case that expects a source needs that page's or file's ID. Knowledge has to be loaded first ([step 11](#11-load-the-knowledge)), and that needs a published agent, so on a first agent test only refusals and actions here, and test answers after publishing.

### 9. Publish it

1. The creator clicks **Submit for approval**. Each other admin gets a direct message from the app with a link to the version.
2. The admin opens the version and checks what it is told to do, what it can reach, what it may do and how many people can use it.
3. The admin ticks the confirmations and clicks **Publish**. The creator gets a direct message.

One admin can do both.

### 10. Make it available in Slack

No agent has to be chosen: people message the app, and each question goes to the right agent among those they may use.

1. In each channel, type `/invite @` and choose the app. In a channel, people reach the agents whose audience includes it.
2. To give a channel a different agent, add it to that agent's audience first, then choose the channel and agent in **Settings**.

### 11. Load the knowledge

Pages and files are read as soon as they are chosen, and again every night at 03:00 UTC. Up to five are read at a time for each organisation; the others show "Waiting to start". The version's page shows how far each one has been read. A Notion page whose ID was typed into the definition, and not chosen with **Choose from Notion**, is read once an admin publishes the agent.

## Check that it works

Send the app a direct message with a question your documents answer. You should get an answer with a numbered link to the source.

If the agent can file requests, ask it for something small. Check the card, click **Submit**, and check the new row in Notion. Set its status to done: the agent should say so in the thread within about 15 minutes.

## If something is wrong

| What you see | What to do |
|---|---|
| "… is installed but not set up yet" | Publish an agent (step 9) |
| "This console is not set up for your Slack workspace" | The app isn't installed there yet (steps 1 and 2) |
| The install is refused because of the allowlist | Send us your workspace ID (step 1) |
| It can't find something your documents say | Look at the version's page: it says how far each page or file has been read. A change made since shows after the next night. Check that the file is a Google Doc, Sheet or Slides file, not a PDF |
| The agent is "unavailable" | Its page in **Agents** says so. **Settings** → **Agent health** names the page or database it can't read. For Notion, check **•••** → **Connections** on it |
| "The agent can only view this document" | Share the document with the agent's address in the role from step 4 |
| A connection is "broken" | **Settings** → **Connections** says what to do. After disconnecting and reconnecting Google Drive, share the files again |

## Optional

- **Budgets:** set a monthly limit on the **Usage** page.
- **Approvals:** turn approval off for the two low-risk actions in **Settings** → **Approvals**.
- **Turning it off:** the **Switches** page stops one agent or everything, at once.
- **The agent as its own Google user:** for companies that block external sharing. Talk to us.
