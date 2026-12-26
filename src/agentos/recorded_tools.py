"""The connector and service of the tools that existed before recorded work named them.

``ToolCallRef.service`` and ``TaskSpec.connector`` say it now. A history, a waiting card or a
watch recorded before those fields is read with this table instead. FROZEN: replaying old
work must give the same words for ever, so a row is never changed, and a new tool gets none.
"""

from __future__ import annotations

# tool: (connector, service)
RECORDED_TOOLS = {
    "add_comment": ("notion", "Notion"),
    "append_row": ("drive", "Google Drive"),
    "comment_on_file": ("drive", "Google Drive"),
    "create_doc_from_template": ("drive", "Google Drive"),
    "create_event": ("calendar", "Google Calendar"),
    "create_item": ("notion", "Notion"),
    "create_slides_from_template": ("drive", "Google Drive"),
    "find_free_times": ("calendar", "Google Calendar"),
    "get_item": ("notion", "Notion"),
    "invite_to_event": ("calendar", "Google Calendar"),
    "list_events": ("calendar", "Google Calendar"),
    "move_event": ("calendar", "Google Calendar"),
    "my_items": ("notion", "Notion"),
    "my_tasks": ("platform", ""),
    "read_doc": ("drive", "Google Drive"),
    "read_form_responses": ("drive", "Google Drive"),
    "read_section": ("drive", "Google Drive"),
    "read_slides": ("drive", "Google Drive"),
    "replace_section": ("drive", "Google Drive"),
    "replace_slide_text": ("drive", "Google Drive"),
    "search_items": ("notion", "Notion"),
    "search_knowledge": ("knowledge", ""),
    "suggest_doc_edit": ("drive", "Google Drive"),
    "suggest_edit": ("drive", "Google Drive"),
}
