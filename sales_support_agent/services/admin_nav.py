"""Shared admin navigation shell for agent.anatainc.com pages."""

from __future__ import annotations

import html
from functools import lru_cache
from pathlib import Path
from typing import Optional


# ---------------------------------------------------------------------------
# Data-driven nav definition. ONE ordered structure replaces the old hardcoded
# `_primary_specs` list and the per-section secondary blocks.
#
# Each subpage is (tool_key, label, href, active_key):
#   tool_key   — the catalog tool that gates this page (used for access filtering
#                AND to compute the access-safe primary href).
#   label      — the pill / primary label.
#   href       — exact destination.
#   active_key — the value of the section's "current sub-page" that highlights it.
#
# A section is shown iff the user can reach at least one of its subpages, and the
# primary link points at the FIRST reachable subpage (the access-safe fix).
# ---------------------------------------------------------------------------
class _NavSubpage:
    __slots__ = ("tool_key", "label", "href", "active_key", "superadmin_only")

    def __init__(self, tool_key: str, label: str, href: str, active_key: str, *, superadmin_only: bool = False) -> None:
        self.tool_key = tool_key
        self.label = label
        self.href = href
        self.active_key = active_key
        self.superadmin_only = superadmin_only


class _NavSection:
    __slots__ = ("key", "label", "primary_active", "subpages")

    def __init__(self, key: str, label: str, primary_active: str, subpages: list) -> None:
        self.key = key
        self.label = label
        self.primary_active = primary_active
        self.subpages = subpages


_NAV_SECTIONS = [
    # Prospecting lives inside Sales, but its implementation pages do not all
    # deserve permanent navigation. Lead Ops and fresh-company sourcing remain
    # reachable from the Company Library workspace.
    _NavSection("sales", "Sales", "sales", [
        _NavSubpage("sales.deals", "Sales Overview", "/admin/sales", "sales_operator"),
        _NavSubpage("sales.deals", "Pipeline", "/admin/sales/deals", "sales_deals"),
        _NavSubpage("sales.deals", "Rep Accountability", "/admin/sales/reps", "sales_reps"),
        _NavSubpage("sales.call", "Call Script", "/admin/sales/call", "sales_call"),
        _NavSubpage("outbound.scoreboard", "Daily Leads", "/admin/outbound/daily", "outbound_daily"),
        _NavSubpage("outbound.scoreboard", "Company Library", "/admin/outbound/leads", "outbound_leads"),
        _NavSubpage("outbound.scoreboard", "Recipes & ICP", "/admin/outbound/recipes", "outbound_recipes"),
        _NavSubpage("outbound.scoreboard", "Outbound Performance", "/admin/outbound/performance", "outbound_performance"),
        _NavSubpage("sales.priorities", "HubSpot Fixes", "/admin/sales/fix-queue", "sales"),
        _NavSubpage("sales.decks", "Sales Assets", "/admin/sales-decks", "sales_decks"),
    ]),
    _NavSection("website_ops", "Website Ops", "website_ops", [
        _NavSubpage("website_ops.seo", "Today", "/admin/website-ops", "seo_dashboard"),
        _NavSubpage("website_ops.seo", "Content", "/admin/website-ops/content", "content"),
        _NavSubpage("website_ops.seo", "Site health", "/admin/website-ops/site-health", "site_health"),
        _NavSubpage("website_ops.reports", "History", "/admin/website-ops/reports", "reports"),
    ]),
    _NavSection("content", "Content", "content", [
        _NavSubpage("content.view", "Content", "/admin/content", "content"),
    ]),
    _NavSection("finance", "Finance", "finance", [
        _NavSubpage("finance", "Finance", "/admin/finances", "finance"),
    ]),
    _NavSection("building", "Building", "building", [
        _NavSubpage("building.manage", "Today", "/admin/building", "building"),
        _NavSubpage("building.manage", "Tenants", "/admin/building/tenants", "building_tenants"),
        _NavSubpage("building.manage", "Contracts", "/admin/building/contracts", "building_contracts"),
        _NavSubpage("building.manage", "Click to sign", "/admin/building/click-to-sign", "building_esign"),
        _NavSubpage("building.content.manage", "Website content", "/admin/building/content", "building_content"),
    ]),
    _NavSection("advertising", "Advertising", "advertising", [
        _NavSubpage("advertising.audit", "Audit", "/admin/advertising/audit", "advertising_audit"),
        _NavSubpage("advertising.audit", "Clients", "/admin/advertising/clients", "advertising_clients"),
        _NavSubpage("advertising.audit", "Profit Calculator", "/admin/advertising/profit-calculator", "advertising_profit_calculator", superadmin_only=True),
        _NavSubpage("advertising.audit", "Bulk Planner", "/admin/advertising/bulk-profitability", "advertising_bulk_profitability", superadmin_only=True),
    ]),
    _NavSection("executive", "Executive", "executive", [
        _NavSubpage("executive.summary", "Executive Summary", "/admin/executive", "executive"),
        _NavSubpage("executive.brand_analysis", "Brand Analysis – Acquisition", "/admin/executive/brand-analysis", "brand_analysis"),
    ]),
    _NavSection("fulfillment", "Fulfillment", "fulfillment", [
        _NavSubpage("fulfillment.rate_sheets", "Sales Pipeline", "/admin/fulfillment/sales", "fulfillment_sales"),
        _NavSubpage("fulfillment.dashboard", "CS Action Queue", "/admin/fulfillment/cs/", "fulfillment_dashboard"),
        _NavSubpage("fulfillment.reports", "CS Reports", "/admin/fulfillment/cs/reports/", "fulfillment_reports"),
    ]),
    _NavSection("hr", "HR", "hr", [
        _NavSubpage("hr.access", "Today", "/admin/hr", "dashboard"),
        _NavSubpage("hr.access", "People", "/admin/hr/employees", "employees"),
        _NavSubpage("hr.access", "Time & Leave", "/admin/hr/time", "time"),
        _NavSubpage("hr.payroll", "Payroll", "/admin/hr/payroll", "payroll"),
        _NavSubpage("hr.payroll", "Preview", "/admin/hr/payroll/preview", "payroll_preview"),
        _NavSubpage("hr.payroll", "Compliance", "/admin/hr/compliance", "compliance"),
        _NavSubpage("hr.payroll", "Setup", "/admin/hr/setup", "setup"),
        _NavSubpage("hr.payroll", "Manage", "/admin/hr/settings", "settings"),
    ]),
    # Access/Team management is intentionally NOT a primary nav section — it lives
    # only in the profile dropdown ("Team"). Keeps the top nav identical on every
    # page.
]


def _nav_item(label: str, href: str, *, active: bool = False, extra_class: str = "") -> str:
    classes = ["top-link"]
    if active:
        classes.append("active")
    if extra_class:
        classes.append(extra_class)
    return f'<a class="{" ".join(classes)}" href="{href}">{html.escape(label)}</a>'


@lru_cache(maxsize=1)
def render_agent_favicon_links() -> str:
    favicon_path = Path(__file__).resolve().parents[2] / "shared" / "anata_brand" / "assets" / "agent-favicon.png"
    try:
        stat = favicon_path.stat()
    except OSError:
        return ""
    version = f"{stat.st_mtime_ns:x}-{stat.st_size:x}"
    href = f"/brand-static/agent-favicon.png?v={version}"
    return (
        f'<link rel="icon" type="image/png" href="{href}">'
        f'<link rel="apple-touch-icon" href="{href}">'
    )


def render_agent_nav_css() -> str:
    return """
      *, *::before, *::after { box-sizing: border-box; }
      body {
        margin: 0;
        overflow-x: hidden;
        background: #f9f7f3;
        color: #2B3644;
        font-family: "Inter", "Roboto", "Segoe UI", sans-serif;
        -webkit-font-smoothing: antialiased;
      }
      :where(a,button,input,select,textarea,summary,[tabindex]):focus-visible {
        outline: 2px solid #2B3644;
        outline-offset: 2px;
        box-shadow: 0 0 0 3px rgba(133,187,218,.48);
      }
      .agent-skip-link {
        position: fixed;
        top: 8px;
        left: 8px;
        z-index: 1000;
        padding: 10px 14px;
        border-radius: 9px;
        background: #2B3644;
        color: #fff;
        font: 700 13px "Montserrat", sans-serif;
        text-decoration: none;
        transform: translateY(-150%);
        transition: transform 120ms ease;
      }
      .agent-skip-link:focus { transform: translateY(0); }
      :root { --agent-topbar-height: 126px; }
      #agent-main-content { scroll-margin-top: var(--agent-topbar-height); }
      .topbar {
        padding: 0;
        border-bottom: 1px solid rgba(43, 54, 68, 0.10);
        background: #ffffff;
        position: sticky;
        top: 0;
        z-index: 50;
        box-shadow: 0 6px 20px rgba(43, 54, 68, 0.05);
      }
      .topbar-inner {
        width: 100%;
        max-width: 1320px;
        margin: 0 auto;
        min-height: 64px;
        padding: 10px 24px;
        display: grid;
        grid-template-columns: auto minmax(0, 1fr) auto;
        align-items: center;
        gap: 22px;
      }
      .topbar-shell {
        width: 100%;
      }
      .agent-mobile-control {
        display: none;
        min-width: 0;
      }
      .agent-mobile-menu {
        position: relative;
      }
      .agent-mobile-menu > summary {
        min-height: 40px;
        display: inline-flex;
        align-items: center;
        justify-content: center;
        gap: 8px;
        padding: 0 13px;
        border: 1px solid rgba(43, 54, 68, 0.14);
        border-radius: 10px;
        background: #fff;
        color: #2B3644;
        cursor: pointer;
        font: 800 12px/1 "Montserrat", sans-serif;
        list-style: none;
      }
      .agent-mobile-menu > summary::-webkit-details-marker { display: none; }
      .agent-mobile-menu > summary::after {
        content: "";
        width: 7px;
        height: 7px;
        border-right: 2px solid currentColor;
        border-bottom: 2px solid currentColor;
        transform: rotate(45deg) translateY(-2px);
      }
      .agent-mobile-menu[open] > summary::after {
        transform: rotate(225deg) translate(-1px, -1px);
      }
      .agent-mobile-menu-panel {
        position: absolute;
        top: calc(100% + 8px);
        left: 0;
        z-index: 110;
        width: min(330px, calc(100vw - 32px));
        max-height: min(70vh, 620px);
        overflow-y: auto;
        padding: 8px;
        border: 1px solid rgba(43, 54, 68, 0.14);
        border-radius: 14px;
        background: #fff;
        box-shadow: 0 18px 48px rgba(43, 54, 68, 0.18);
      }
      .agent-mobile-menu:not([open]) > .agent-mobile-menu-panel { display: none; }
      .agent-mobile-menu-group {
        display: grid;
        gap: 3px;
      }
      .agent-mobile-menu-group + .agent-mobile-menu-group {
        margin-top: 8px;
        padding-top: 8px;
        border-top: 1px solid rgba(43, 54, 68, 0.08);
      }
      .agent-mobile-menu-label {
        padding: 7px 10px 4px;
        color: rgba(43, 54, 68, 0.54);
        font: 800 10px/1.2 "Montserrat", sans-serif;
        letter-spacing: .08em;
        text-transform: uppercase;
      }
      .agent-mobile-menu-link {
        display: flex;
        align-items: center;
        min-height: 42px;
        padding: 9px 11px;
        border-radius: 9px;
        color: #2B3644;
        font: 700 13px/1.35 "Montserrat", sans-serif;
        text-decoration: none;
      }
      .agent-mobile-menu-link:hover { background: rgba(43, 54, 68, 0.05); }
      .agent-mobile-menu-link.active {
        background: rgba(133, 187, 218, 0.22);
        box-shadow: inset 3px 0 0 #5E9FC4;
      }
      .brandmark {
        display: inline-flex;
        align-items: center;
        gap: 0;
        font-family: "Montserrat", sans-serif;
        font-weight: 900;
        font-size: 25px;
        line-height: 1;
        letter-spacing: -0.03em;
        color: #2B3644;
        text-decoration: none;
      }
      .brandmark .dot {
        color: #85BBDA;
      }
      .top-actions {
        display: flex;
        align-items: center;
        gap: 4px;
        min-width: 0;
        overflow-x: auto;
        scrollbar-width: none;
      }
      .top-actions::-webkit-scrollbar { display: none; }
      .top-actions--secondary {
        gap: 4px;
      }
      .top-link {
        display: inline-flex;
        align-items: center;
        justify-content: center;
        min-height: 36px;
        padding: 0 12px;
        border-radius: 9px;
        background: transparent;
        border: 1px solid transparent;
        color: #2B3644;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 12px;
        white-space: nowrap;
        text-decoration: none;
        transition: background 140ms ease, color 140ms ease, border-color 140ms ease;
      }
      .top-link:hover {
        background: rgba(43, 54, 68, 0.06);
        border-color: rgba(43, 54, 68, 0.08);
      }
      .top-link.active {
        background: #2B3644;
        border-color: #2B3644;
        color: #fff;
        box-shadow: none;
      }
      .top-link--secondary {
        min-height: 32px;
        padding: 0 11px;
        background: transparent;
        border-color: transparent;
        font-size: 12px;
      }
      .top-link--secondary.active {
        background: rgba(133, 187, 218, 0.22);
        border-color: rgba(133, 187, 218, 0.52);
        color: #2B3644;
        box-shadow: inset 0 -2px 0 #85BBDA;
      }
      .topbar-divider {
        height: 1px;
        background: rgba(43, 54, 68, 0.08);
      }
      .topbar-section-band {
        width: 100%;
        background: #f9f7f3;
      }
      .topbar-section-row {
        width: 100%;
        max-width: 1320px;
        margin: 0 auto;
        display: flex;
        align-items: center;
        gap: 12px;
        min-height: 48px;
        padding: 7px 24px;
        overflow-x: auto;
        scrollbar-width: none;
      }
      .topbar-section-row::-webkit-scrollbar { display:none; }
      .top-actions--secondary.has-more-left {
        mask-image: linear-gradient(to right, transparent, black 20px);
      }
      .top-actions--secondary.has-more-right {
        mask-image: linear-gradient(to left, transparent, black 20px);
      }
      .top-actions--secondary.has-more-left.has-more-right {
        mask-image: linear-gradient(to right, transparent, black 20px, black calc(100% - 20px), transparent);
      }
      .topbar-section-label {
        font-family: "Montserrat", sans-serif;
        font-size: 10px;
        font-weight: 800;
        letter-spacing: 0.08em;
        text-transform: uppercase;
        color: rgba(43, 54, 68, 0.48);
        white-space: nowrap;
      }
      /* User chip + dropdown */
      .user-chip {
        position: relative;
        display: inline-flex;
        align-items: center;
        gap: 5px;
        padding: 0 10px 0 5px;
        min-height: 38px;
        border-radius: 10px;
        background: #fff;
        border: 1px solid rgba(43, 54, 68, 0.12);
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 13px;
        color: #2B3644;
        cursor: pointer;
        user-select: none;
        transition: border-color 120ms ease, box-shadow 120ms ease;
        justify-self: end;
        width: max-content;
      }
      .user-chip > summary {
        display: inline-flex;
        align-items: center;
        gap: 5px;
        list-style: none;
        outline: none;
      }
      .user-chip > summary::-webkit-details-marker { display: none; }
      .user-chip:hover {
        border-color: rgba(43, 54, 68, 0.22);
        box-shadow: 0 4px 12px rgba(43, 54, 68, 0.08);
      }
      .user-chip-avatar {
        width: 32px;
        height: 32px;
        border-radius: 50%;
        background: #85BBDA;
        display: flex;
        align-items: center;
        justify-content: center;
        font-size: 12px;
        color: #fff;
        font-weight: 900;
        flex-shrink: 0;
        overflow: hidden;
      }
      .user-chip-avatar img {
        width: 100%;
        height: 100%;
        object-fit: cover;
        display: block;
      }
      .user-chip-caret {
        font-size: 9px;
        color: rgba(43,54,68,0.4);
        margin-left: 2px;
      }
      .user-dropdown {
        display: none;
        position: absolute;
        top: calc(100% + 6px);
        right: 0;
        min-width: 220px;
        background: #fff;
        border: 1px solid rgba(43, 54, 68, 0.12);
        border-radius: 14px;
        box-shadow: 0 16px 40px rgba(43, 54, 68, 0.14);
        padding: 6px;
        z-index: 100;
      }
      .user-chip[open] .user-dropdown {
        display: block;
      }
      .user-dropdown-profile {
        padding: 10px 14px 10px;
        border-bottom: 1px solid rgba(43,54,68,0.07);
        margin-bottom: 4px;
      }
      .user-dropdown-profile-name {
        font-family: "Montserrat", sans-serif;
        font-size: 13px;
        font-weight: 800;
        color: #2B3644;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
        max-width: 190px;
      }
      .user-dropdown-profile-email {
        font-family: "Inter", sans-serif;
        font-size: 12px;
        font-weight: 500;
        color: rgba(43,54,68,0.6);
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
        max-width: 190px;
        margin-top: 1px;
      }
      .user-dropdown-profile-role {
        font-family: "Montserrat", sans-serif;
        font-size: 10px;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: rgba(43,54,68,0.45);
        margin-top: 2px;
      }
      .user-dropdown-divider {
        height: 1px;
        background: rgba(43,54,68,0.07);
        margin: 4px 0;
      }
      .user-dropdown a {
        display: flex;
        align-items: center;
        gap: 9px;
        padding: 9px 14px;
        border-radius: 8px;
        font-family: "Montserrat", sans-serif;
        font-weight: 700;
        font-size: 13px;
        color: #2B3644;
        text-decoration: none;
        transition: background 100ms ease;
      }
      .user-dropdown a:hover {
        background: rgba(43, 54, 68, 0.05);
      }
      .user-dropdown a .ud-icon {
        font-size: 15px;
        width: 18px;
        text-align: center;
        flex-shrink: 0;
      }
      .user-dropdown a.logout-link {
        color: #8b4c42;
        border-top: 1px solid rgba(43,54,68,0.07);
        margin-top: 4px;
        border-radius: 0 0 8px 8px;
      }
      .user-dropdown a.logout-link:hover {
        background: rgba(139,76,66,0.06);
      }
      @media (max-width: 960px) {
        .topbar-inner { gap: 12px; padding-inline: 16px; }
        .brandmark {
          font-size: 24px;
        }
      }
      @media (max-width: 760px) {
        :root { --agent-topbar-height: 72px; }
        .topbar-inner {
          min-height: 64px;
          grid-template-columns: auto minmax(0, 1fr) auto;
          gap: 10px;
          padding: 10px 16px;
        }
        .topbar-inner > .top-actions,
        .topbar-divider,
        .topbar-section-band { display: none; }
        .agent-mobile-control {
          display: block;
          justify-self: start;
        }
        .brandmark { font-size: 23px; }
        .user-chip { min-height: 40px; }
      }
      @media (prefers-reduced-motion: reduce) {
        *, *::before, *::after { scroll-behavior: auto !important; transition-duration: 0.01ms !important; }
      }
      """


def render_agent_nav_styles() -> str:
    """Compatibility helper for legacy renderers that embed shell CSS."""
    return render_agent_nav_css()


@lru_cache(maxsize=1)
def render_agent_stylesheet_links() -> str:
    """Return cacheable stylesheet references for migrated Agent pages."""
    source_path = Path(__file__).resolve()
    try:
        stat = source_path.stat()
        version = f"{stat.st_mtime_ns:x}-{stat.st_size:x}"
    except OSError:
        version = "1"
    return (
        f'<link rel="stylesheet" href="/admin/assets/navigation.css?v={version}">'
        '<link rel="stylesheet" href="/static/admin.css?v=2">'
    )


def _user_chip_html(user: Optional[dict]) -> str:
    if not user:
        return """<details class="user-chip">
      <summary aria-label="Account menu">
        <span class="user-chip-avatar" aria-hidden="true">A</span>
        <span class="user-chip-caret" aria-hidden="true">&#9660;</span>
      </summary>
      <div class="user-dropdown">
        <div class="user-dropdown-profile">
          <div class="user-dropdown-profile-name">Agent account</div>
        </div>
        <a href="/admin/logout" class="logout-link"><span class="ud-icon">&#8594;</span> Log out</a>
      </div>
    </details>"""
    name_raw = (user.get("name") or user.get("email") or "User").strip()
    name = html.escape(name_raw)
    email = html.escape(user.get("email") or "")
    role_raw = user.get("role") or user.get("role_name") or ""
    is_superadmin = bool(user.get("is_superadmin"))
    permissions = user.get("permissions") or set()
    can_manage = is_superadmin or "access.manage" in permissions
    role = html.escape(role_raw or ("Super-admin" if is_superadmin else ""))

    # Initials from first + last name; a single token (e.g. an email) gets
    # just its first letter.
    parts = [p for p in name_raw.split() if p]
    if len(parts) >= 2:
        initials = (parts[0][0] + parts[-1][0]).upper()
    else:
        initials = (parts[0][0].upper() if parts else "?")

    picture = (user.get("picture") or "").strip()
    if picture.startswith("https://"):
        avatar = f'<span class="user-chip-avatar"><img src="{html.escape(picture)}" alt="{initials}" referrerpolicy="no-referrer"></span>'
    else:
        avatar = f'<span class="user-chip-avatar">{initials}</span>'

    team_link = ""
    settings_link = ""
    if can_manage:
        team_link = '<a href="/admin/access"><span class="ud-icon">&#128101;</span> Team</a>'
        settings_link = '<a href="/admin/settings"><span class="ud-icon">&#9881;&#65039;</span> Settings</a>'

    show_name_line = bool(name_raw and name_raw != (user.get("email") or ""))
    return f"""<details class="user-chip">
      <summary title="{email or name}" aria-label="Account menu for {name}">
        {avatar}
        <span class="user-chip-caret" aria-hidden="true">&#9660;</span>
      </summary>
      <div class="user-dropdown">
        <div class="user-dropdown-profile">
          {f'<div class="user-dropdown-profile-name">{name}</div>' if show_name_line else ""}
          <div class="user-dropdown-profile-email">{email or name}</div>
          {f'<div class="user-dropdown-profile-role">{role}</div>' if role else ""}
        </div>
        {team_link}
        {settings_link}
        <a href="/admin/logout" class="logout-link"><span class="ud-icon">&#8594;</span> Log out</a>
      </div>
    </details>"""


def render_agent_nav(active: str = "", *, website_ops_section: str = "", sales_section: str = "", advertising_section: str = "", executive_section: str = "", fulfillment_section: str = "", hr_section: str = "", permissions: Optional[set] = None, is_superadmin: bool = False, user: Optional[dict] = None, include_content_target: bool = False) -> str:
    # Per-tool nav filtering. When neither permissions nor is_superadmin is
    # supplied, we keep the legacy "show everything" behaviour (the routes
    # themselves are still guarded server-side). The Access admin link is the
    # one exception: it only ever appears when explicitly granted.
    _granted: Optional[set] = None
    user_permissions = None
    if permissions is None and user is not None and ("permissions" in user or "is_superadmin" in user):
        user_permissions = user.get("permissions")
        if user_permissions is None:
            user_permissions = set()
    if is_superadmin or bool((user or {}).get("is_superadmin")):
        _granted = None  # superadmin sees all
        _show_all = True
    elif permissions is not None or user_permissions is not None:
        permissions = permissions if permissions is not None else user_permissions
        _granted = set(permissions)
        _show_all = False
    else:
        _show_all = True  # legacy callers that didn't pass permissions

    def _can(key: str) -> bool:
        if _show_all:
            return True
        if _granted is None:
            return False
        from sales_support_agent.services.access.catalog import grants_tool
        return grants_tool(_granted, key)

    primary_active = "website_ops" if active in {"website_ops", "seo_dashboard", "queries", "queue", "reports"} else active
    if active in {"sales", "sales_decks", "sales_reps"}:
        primary_active = "sales"
    if active in {"finance", "finances"}:
        primary_active = "finance"
    if active == "content":
        primary_active = "content"
    if active == "building" or active.startswith("building_"):
        primary_active = "building"
    if active in {"advertising", "advertising_audit", "advertising_clients", "advertising_profit_calculator", "advertising_bulk_profitability"}:
        primary_active = "advertising"
    # Outbound pages highlight the Sales tab (Outbound is a Sales sub-page).
    if active in {"outbound", "outbound_scoreboard", "outbound_brands", "outbound_leadops", "outbound_leads", "outbound_daily", "outbound_recipes", "outbound_performance"}:
        primary_active = "sales"
    if active in {"executive", "brand_analysis"}:
        primary_active = "executive"
    if active in {"fulfillment", "fulfillment_sales", "fulfillment_dashboard", "fulfillment_reports", "fulfillment_latest"}:
        primary_active = "fulfillment"
    if active in {"access", "access_users", "access_roles", "access_invites", "access_requests"}:
        primary_active = "access"
    if active == "hr" or active.startswith("hr_"):
        primary_active = "hr"

    # Per-section "current sub-page" — preserves today's active-highlight logic
    # exactly. Each section reads from its dedicated *_section kwarg (falling back
    # to the same defaults as before); fulfillment derives from `active`.
    _current_subpage = {
        "sales": sales_section or active,
        "website_ops": website_ops_section or ("seo_dashboard" if active == "website_ops" else active),
        "content": active,
        "advertising": advertising_section or ("advertising_audit" if active == "advertising" else active),
        "executive": executive_section or ("executive" if active == "executive" else active),
        "finance": active,
        "building": active,
        "outbound": active,
        "fulfillment": fulfillment_section or (website_ops_section if website_ops_section.startswith("fulfillment_") else "") or ("fulfillment_sales" if active == "fulfillment" else active),
        "hr": hr_section or ("dashboard" if active == "hr" else active.removeprefix("hr_")),
    }

    nav_items: list = []
    mobile_nav_items: list = []
    active_section_label = ""
    active_section_subpages: list = []
    active_section_current = ""
    for section in _NAV_SECTIONS:
        accessible = [
            sp for sp in section.subpages
            if _can(sp.tool_key) and (is_superadmin or not sp.superadmin_only)
        ]
        if not accessible:
            continue  # zero reachable pages — section is hidden (was _can_section)

        is_primary_active = primary_active == section.primary_active
        primary_href = accessible[0].href  # first page the user can actually open
        current = _current_subpage.get(section.primary_active, active)
        if is_primary_active and len(accessible) > 1:
            active_section_label = section.label
            active_section_subpages = accessible
            active_section_current = current

        primary_label = accessible[0].label if len(accessible) == 1 else section.label
        nav_items.append(_nav_item(primary_label, primary_href, active=is_primary_active))
        mobile_class = "agent-mobile-menu-link active" if is_primary_active else "agent-mobile-menu-link"
        mobile_nav_items.append(
            f'<a class="{mobile_class}" href="{primary_href}">{html.escape(primary_label)}</a>'
        )

    active_section_row = ""
    mobile_section_group = ""
    if active_section_subpages:
        secondary_pills = "".join(
            _nav_item(sp.label, sp.href, active=(active_section_current == sp.active_key), extra_class="top-link--secondary")
            for sp in active_section_subpages
        )
        active_section_row = f"""
        <div class="topbar-divider"></div>
        <div class="topbar-section-band">
          <div class="topbar-section-row" aria-label="{html.escape(active_section_label)} pages">
            <span class="topbar-section-label">{html.escape(active_section_label)} pages</span>
            <nav class="top-actions top-actions--secondary">
              {secondary_pills}
            </nav>
          </div>
        </div>
        """
        mobile_section_links = "".join(
            f'<a class="agent-mobile-menu-link{" active" if active_section_current == sp.active_key else ""}" '
            f'href="{sp.href}">{html.escape(sp.label)}</a>'
            for sp in active_section_subpages
        )
        mobile_section_group = f"""
          <div class="agent-mobile-menu-group">
            <div class="agent-mobile-menu-label">{html.escape(active_section_label)} pages</div>
            {mobile_section_links}
          </div>
        """

    mobile_current_label = html.escape(active_section_label or "Agent")
    mobile_menu = f"""
      <div class="agent-mobile-control">
        <details class="agent-mobile-menu">
          <summary aria-label="Open Agent navigation"><span>{mobile_current_label}</span><span aria-hidden="true">Menu</span></summary>
          <div class="agent-mobile-menu-panel">
            <nav class="agent-mobile-menu-group" aria-label="Mobile main navigation">
              <div class="agent-mobile-menu-label">Agent tools</div>
              {"".join(mobile_nav_items)}
            </nav>
            {mobile_section_group}
          </div>
        </details>
      </div>
    """

    # Access/Team management is intentionally NOT a primary nav section — it lives
    # only in the profile dropdown ("Team"), so the top bar stays identical on
    # every page.
    content_target = (
        '<div id="agent-main-content" tabindex="-1"></div>'
        if include_content_target
        else ""
    )
    return f"""
    <a class="agent-skip-link" href="#agent-main-content">Skip to content</a>
    <header class="topbar">
      <div class="topbar-shell">
        <div class="topbar-inner">
          <a class="brandmark" href="/admin">agent<span class="dot">.</span></a>
          {mobile_menu}
          <nav class="top-actions" aria-label="Main navigation">
            {"".join(nav_items)}
          </nav>
          {_user_chip_html(user)}
        </div>
        {active_section_row}
      </div>
    </header>
    <script>
      (() => {{
        const topbar = document.querySelector('.topbar');
        if (!topbar) return;
        const updateTopbarHeight = () => {{
          document.documentElement.style.setProperty(
            '--agent-topbar-height', `${{topbar.getBoundingClientRect().height}}px`
          );
        }};
        updateTopbarHeight();
        if (typeof ResizeObserver !== 'undefined') {{
          new ResizeObserver(updateTopbarHeight).observe(topbar);
        }} else {{
          window.addEventListener('resize', updateTopbarHeight, {{ passive: true }});
        }}
      }})();
    </script>
    {content_target}
    <script src="/static/admin-interactions.js?v=3" defer></script>
    """
