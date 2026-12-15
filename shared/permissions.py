INTERACTIVE_ROLES = frozenset({"viewer", "analyst", "admin"})
WRITE_ROLES = frozenset({"analyst", "admin"})
ROLES = INTERACTIVE_ROLES | {"research"}

TOOL_ROLES = {
    "describe_dataset": ROLES,
    "read_crm": INTERACTIVE_ROLES,
    "read_erp": WRITE_ROLES,
    "query_gold": INTERACTIVE_ROLES,
    "get_lineage": INTERACTIVE_ROLES,
    "search_documents": ROLES,
    "get_document": ROLES,
    "create_credit_request": WRITE_ROLES,
    "run_python": INTERACTIVE_ROLES,
    "ask_research_agent": WRITE_ROLES,
}

# The non-human research identity uses the viewer document tier.
DOCUMENT_ROLES = {
    "viewer": ["viewer"],
    "research": ["viewer"],
    "analyst": ["viewer", "analyst"],
    "admin": ["viewer", "analyst", "admin"],
}
