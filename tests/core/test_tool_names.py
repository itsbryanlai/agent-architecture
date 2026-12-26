"""No reply shows a person the internal name of a function."""

import pytest

from agentos import ids
from agentos.connectors.manifest import Stopped, ToolSet
from agentos.models import LLMResponse, ToolCall
from agentos.tool_names import without_tool_names
from tests.conftest import TENANT, eventually
from tests.helpers.catalog import CLOSE, LOOK_UP, custom_tool
from tests.helpers.conversation import CHANNEL, THREAD, inbound, start_conversation, stored_history

EDIT = "“Suggest an edit to a section of a Doc”"
CREATE = "“Create Notion items”"
COMMENT = "“Comment on Notion items”"
SEARCH = "“Search Notion items”"


@pytest.mark.parametrize(
    ("reply", "shown"),
    [
        (
            "I tried the `suggest_edit` function, but it failed.",
            f"I tried the {EDIT}, but it failed.",
        ),
        ("I used the function `suggest_edit` for this.", f"I used the {EDIT} for this."),
        ("suggest_edit is not available.", f"{EDIT} is not available."),
        ("Suggest_edit is not available.", f"{EDIT} is not available."),
        ("I called **suggest_edit** twice.", f"I called **{EDIT}** twice."),
        ("I called suggest\\_edit twice.", f"I called {EDIT} twice."),
        ('I called `suggest_edit(section="Intro")`.', f"I called {EDIT}."),
        ("Two `create_item` calls failed.", f"Two {CREATE} calls failed."),
        ("The `create_item`s failed.", f"The {CREATE} failed."),
        ("- search_items\n- create_item", f"- {SEARCH}\n- {CREATE}"),
        ("The `create_item` and `add_comment` tools", f"The {CREATE} and {COMMENT}"),
        ("Usé la función `suggest_edit` para esto.", f"Usé la función {EDIT} para esto."),
        ("Ich habe das Tool `suggest_edit` benutzt.", f"Ich habe das {EDIT} benutzt."),
        ("我用了suggest_edit工具。", f"我用了{EDIT}工具。"),
        ("```\nsuggest_edit(section='x')\n```", f"```\n{EDIT}\n```"),
        ("functions.suggest_edit failed", f"{EDIT} failed"),
        ("tools.create_item failed", f"{CREATE} failed"),
        ("`x_ab12cd34ef_close_ticket_0d6ff1` failed.", "“Use a connected system” failed."),
        (
            "Use `my_tasks` tool or `search_knowledge` [1].",
            "Use “List your requests” or “Search the documents” [1].",
        ),
        ("I showed it with offer_picker.", "I showed it with “Choose pages, lists or files”."),
        (
            "See https://x.test/create_item/a [create_item](https://x.test/create_item)",
            f"See https://x.test/create_item/a [{CREATE}](https://x.test/create_item)",
        ),
        ("<https://x.test/create_item|the docs>", "<https://x.test/create_item|the docs>"),
        ("x.test/create_item, create_item@x.test", "x.test/create_item, create_item@x.test"),
        ("The column my_create_item_id", "The column my_create_item_id"),
        ("I read `create_item.py`.", "I read `create_item.py`."),
        ("I can suggest an edit.", "I can suggest an edit."),
        ("I can `find` it.", "I can `find` it."),
        ("The passage says so [1][2].", "The passage says so [1][2]."),
    ],
)
def test_a_reply_shows_what_an_action_is_called_not_its_function(reply, shown):
    """Fails if a reply shows a function's name, or a link, an address, a file or an ordinary
    word is changed."""
    resp = LLMResponse(reply, [], "end_turn", content=[{"type": "text", "text": reply}])

    out = without_tool_names(resp, "Can you fix the VPN page?")

    assert (out.text, out.content) == (shown, [{"type": "text", "text": shown}])


def test_an_action_of_a_tenants_own_system_is_shown_by_its_title():
    """Fails if a reply shows the made-up name of such an action, also of one that is paused."""
    tools = ToolSet({LOOK_UP: custom_tool(LOOK_UP, "Look up tickets")})
    tools.stopped[CLOSE] = Stopped("Close tickets", "Tickets", "is paused")
    reply = LLMResponse(f"`{LOOK_UP}` worked, {CLOSE.upper()} did not.", [], "end_turn")

    out = without_tool_names(reply, "", tools)

    assert out.text == "“Look up tickets” worked, “Close tickets” did not."


async def test_a_turn_posts_and_keeps_the_label_and_leaves_the_persons_own_word(harness):
    """Fails if Slack or the thread's history gets a function's name from the model, a tool call
    or a thinking block is changed, or a name the person asked about is taken out."""
    h = harness
    thinking = {"type": "thinking", "thinking": "search_items first", "signature": "sig"}
    call = {"type": "tool_use", "id": "tu_1", "name": "search_items", "input": {"query": "vpn"}}
    h.llm.queue(
        LLMResponse(
            "I'll use `search_items`.",
            [ToolCall("tu_1", "search_items", {"query": "vpn"})],
            "tool_use",
            content=[thinking, {"type": "text", "text": "I'll use `search_items`."}, call],
        ),
        LLMResponse("search_items found nothing, and I have no create_item.", [], "end_turn"),
    )

    await start_conversation(h, inbound("Ev1", "Is create_item on, and is there a VPN item?"))
    conv = ids.conversation_id(TENANT, CHANNEL, THREAD)

    async def answered() -> bool:
        return len(await stored_history(h, conv)) == 4

    await eventually(answered)
    answer = f"{SEARCH} found nothing, and I have no create_item."
    kept = [m["content"] for m in await stored_history(h, conv) if m["role"] == "assistant"]
    assert h.slack.updates()[-1]["text"] == answer
    assert kept == [
        [thinking, {"type": "text", "text": f"I'll use {SEARCH}."}, call],
        [{"type": "text", "text": answer}],
    ]
