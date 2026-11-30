"""Growth Plan Synopsis — sessions-gap math + 5-channel breakdown.

Plan B from /Users/davidnarayan/.claude/plans/let-s-get-you-caught-goofy-lampson.md.
Reverse-engineers current sessions from `units / CVR`, derives the gap to a
user-supplied goal, and routes the delta across five channels (organic,
on-channel paid, off-channel paid, affiliate, retargeting/LTV).

Defaults are calibrated against cited 2025–2026 industry benchmarks; each card
in the rendered slide carries a small Source line so a prospect sees the
citation.

Anata-specific: the off-channel paid CPC defaults to $0.15 because Anata runs
storefront-link traffic optimized for Amazon's external-traffic signal (which
lifts organic rank on adjacent keywords), not direct-response performance.
The methodology footnote on the slide makes this explicit.
"""

from __future__ import annotations

import html
import math
import re
from dataclasses import dataclass, field
from typing import Any


# ---------------------------------------------------------------------------
# Defaults (cited in the slide methodology footnote)
# ---------------------------------------------------------------------------

DEFAULT_CONVERSION_RATE_PCT: float = 15.0

# Visible on the growth slide itself. A category label is not a substitute.
DIRECTIONAL_ESTIMATES_NOTE = (
    "Directional estimates. Session, unit, and revenue figures in this growth model "
    "are planning assumptions drawn from the listing sample and the stated conversion rate. "
    "They are not a forecast or a guarantee."
)
DEFAULT_GOAL_MULTIPLIER: float = 3.0  # if user doesn't set a goal, multiply current sessions by this

# Channel mix defaults (must sum to 100). Mirrors the napkin-math the user
# walks through with prospects today.
DEFAULT_MIX = {
    "organic": 30.0,
    "on_channel_paid": 25.0,
    "off_channel_paid": 20.0,
    "affiliate": 15.0,
    "retargeting": 10.0,
}

# Channel-cost defaults
# - on_channel_cpc: Pacvue Q1 2026 supplements range $2.50–$7.00, anchor low end
# - off_channel_cpc: $0.15 is the Anata storefront-traffic strategy CPC, NOT
#   the WordStream direct-PDP supplements CPC ($1.81); see methodology footnote.
# - dsp_prospecting_cpm: $5–$25 typical (Sequence Commerce 2026); anchor mid-low
# - dsp_retargeting_cpm: supplements toward higher end of the range
# - dsp_avg_ctr_pct: Sequence Commerce 2026 (0.42% baseline)
# - retargeting_ctr_multiplier: 2–10x lift typical, anchor 3x mid
DEFAULT_ON_CHANNEL_CPC: float = 3.00
DEFAULT_OFF_CHANNEL_CPC: float = 0.15
DEFAULT_DSP_PROSPECTING_CPM: float = 10.00
DEFAULT_DSP_RETARGETING_CPM: float = 13.00
DEFAULT_DSP_AVG_CTR_PCT: float = 0.42
DEFAULT_RETARGETING_CTR_MULTIPLIER: float = 3.0

# Affiliate sub-model defaults
DEFAULT_VIDEOS_PER_MONTH: int = 8
DEFAULT_AVG_IMPRESSIONS_PER_VIDEO: int = 50_000
DEFAULT_SHOPPABLE_CTR_PCT: float = 2.0
DEFAULT_TIKTOK_PLATFORM_COMMISSION_PCT: float = 7.0
DEFAULT_CREATOR_COMMISSION_PCT: float = 13.0
DEFAULT_HYBRID_FLAT_FEE_PER_VIDEO: float = 0.0
DEFAULT_TIKTOK_TO_AMAZON_CVR_UPLIFT: float = 0.85  # directional drag vs cold paid

# Retargeting sub-model defaults
DEFAULT_AUDIENCE_WINDOW_DAYS: int = 60
DEFAULT_FREQUENCY_CAP: int = 4
DEFAULT_REPEAT_CVR_MULTIPLIER: float = 2.5  # directional
DEFAULT_BTP_REDEMPTION_PCT: float = 5.0  # directional
DEFAULT_TACOS_TARGET_PCT: float = 15.0


# ---------------------------------------------------------------------------
# Inputs / output dataclasses
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GrowthPlanInputs:
    """Form-supplied inputs. All fields have defaults so callers can pass
    sparse partial inputs and rely on the defaults for the rest."""

    # Plan-level
    conversion_rate_pct: float = DEFAULT_CONVERSION_RATE_PCT
    goal_monthly_sessions: int | None = None  # None → derive from goal_multiplier or top-3 avg
    goal_multiplier: float = DEFAULT_GOAL_MULTIPLIER
    average_order_value: float | None = None  # None → use target listing price
    tacos_target_pct: float = DEFAULT_TACOS_TARGET_PCT

    # Channel mix (percentages, must sum to 100)
    mix_organic: float = DEFAULT_MIX["organic"]
    mix_on_channel_paid: float = DEFAULT_MIX["on_channel_paid"]
    mix_off_channel_paid: float = DEFAULT_MIX["off_channel_paid"]
    mix_affiliate: float = DEFAULT_MIX["affiliate"]
    mix_retargeting: float = DEFAULT_MIX["retargeting"]

    # Channel-cost inputs
    on_channel_cpc: float = DEFAULT_ON_CHANNEL_CPC
    off_channel_cpc: float = DEFAULT_OFF_CHANNEL_CPC
    dsp_prospecting_cpm: float = DEFAULT_DSP_PROSPECTING_CPM
    dsp_retargeting_cpm: float = DEFAULT_DSP_RETARGETING_CPM
    retargeting_ctr_pct: float = field(
        default=DEFAULT_DSP_AVG_CTR_PCT * DEFAULT_RETARGETING_CTR_MULTIPLIER
    )

    # Affiliate sub-model
    videos_per_month: int = DEFAULT_VIDEOS_PER_MONTH
    avg_impressions_per_video: int = DEFAULT_AVG_IMPRESSIONS_PER_VIDEO
    shoppable_ctr_pct: float = DEFAULT_SHOPPABLE_CTR_PCT
    tiktok_platform_commission_pct: float = DEFAULT_TIKTOK_PLATFORM_COMMISSION_PCT
    creator_commission_pct: float = DEFAULT_CREATOR_COMMISSION_PCT
    hybrid_flat_fee_per_video: float = DEFAULT_HYBRID_FLAT_FEE_PER_VIDEO
    cogs_per_unit: float = 0.0
    shipping_per_unit: float = 0.0
    tiktok_to_amazon_cvr_uplift: float = DEFAULT_TIKTOK_TO_AMAZON_CVR_UPLIFT

    # Retargeting sub-model
    audience_window_days: int = DEFAULT_AUDIENCE_WINDOW_DAYS
    frequency_cap: int = DEFAULT_FREQUENCY_CAP
    repeat_cvr_multiplier: float = DEFAULT_REPEAT_CVR_MULTIPLIER
    btp_redemption_pct: float = DEFAULT_BTP_REDEMPTION_PCT

    def mix_total_pct(self) -> float:
        return (
            self.mix_organic
            + self.mix_on_channel_paid
            + self.mix_off_channel_paid
            + self.mix_affiliate
            + self.mix_retargeting
        )

    def validate(self) -> list[str]:
        """Return list of human-readable validation errors; empty list = OK."""
        errors: list[str] = []
        if not (0 < self.conversion_rate_pct <= 100):
            errors.append("Conversion rate must be between 0 and 100 (exclusive of 0).")
        if not (0 < self.tacos_target_pct <= 100):
            errors.append("TACOS target must be between 0 and 100 (exclusive of 0).")
        total = self.mix_total_pct()
        if abs(total - 100.0) > 0.01:
            errors.append(f"Channel mix percentages must sum to 100; got {total:.1f}.")
        if self.mix_affiliate > 0:
            if self.cogs_per_unit <= 0:
                errors.append("COGS per unit is required when affiliate mix > 0.")
            if self.shipping_per_unit < 0:
                errors.append("Shipping per unit cannot be negative.")
        return errors


@dataclass(frozen=True)
class GrowthChannel:
    """One row in the channel-mix table."""

    key: str  # 'organic' | 'on_channel_paid' | 'off_channel_paid' | 'affiliate' | 'retargeting'
    label: str
    mix_pct: float
    sessions: int
    monthly_cost: float
    detail: str  # short subtitle line ("@ $0.15 CPC", "8 videos × 50,000 imps × 2% CTR", etc.)
    source_label: str
    # Richer per-channel detail (PR22):
    campaign_description: str = ""  # what tactics actually run (2–3 lines)
    strategic_why: str = ""  # why this channel exists in the mix (1–2 lines)
    expected_units: int = 0
    expected_revenue: float = 0.0
    is_directional: bool = False
    # PR26: which phase the channel first comes online in (1–4).
    # Used to filter the funnel visual per phase tab and to order the
    # implementation roadmap.
    first_active_phase: int = 1
    # PR29: per-phase ramp curve (P1, P2, P3, P4) — fraction of full
    # `sessions` allocation actually delivered by END of each phase.
    # Default (1.0, 1.0, 1.0, 1.0) preserves prior step-function behavior
    # for any caller that doesn't override; per-channel factories below
    # set realistic curves grounded in published industry timelines.
    ramp_pct_by_phase: tuple[float, float, float, float] = (1.0, 1.0, 1.0, 1.0)


# ---------------------------------------------------------------------------
# Implementation phases (PR26)
# ---------------------------------------------------------------------------
# Maps the 5-channel mix onto a 4-phase rollout. Phase mapping derives from
# typical setup time + dependency requirements per channel:
#   Phase 1 (Foundation, D0–14):  organic, on_channel_paid (SP launches first)
#   Phase 2 (Acceleration, W3–8): + off_channel_paid
#   Phase 3 (Scale, W8–16):       + affiliate (creator outreach lead time)
#   Phase 4 (LTV, M4+):           + retargeting (audience build prerequisite)
#
# Sources / citations populated by the research agent (PR27 will replace
# placeholder citations with real ones).


@dataclass(frozen=True)
class GrowthPhase:
    id: int
    key: str  # e.g. "foundation", "acceleration"
    label: str
    window_label: str  # human-readable window: "Days 0–14"
    summary: str  # one-line summary of phase intent
    channels_added: list[str]  # channel keys that come online THIS phase
    milestones: list[str] = field(default_factory=list)  # week-by-week tasks
    success_gate: str = ""


# The roadmap spans up to 24 months. Setup still happens early, but category-
# benchmark traffic is an operating target, not a promised 12-month outcome.
# Later phases leave room for creative iteration, inventory, creator
# recruitment, audience formation, and repeat-purchase evidence.
PHASES: list[GrowthPhase] = [
    GrowthPhase(
        id=1,
        key="foundation",
        label="Foundation",
        window_label="Months 1–3",
        summary="Brand Registry + listing optimization + first paid demand capture; organic indexing begins compounding.",
        channels_added=["organic", "on_channel_paid"],
        milestones=[
            "Wk 1–2: Submit/confirm Brand Registry (~10 business days approval); rewrite title (≤200 chars), 5 bullets, 7 backend keywords, image stack on hero SKU.",
            "Wk 2–4: Publish A+ Content (auto-eligible once Brand Registry approves); build Storefront v1 (4–8 hr build, 24–72 hr Amazon review).",
            "Wk 2: Launch Sponsored Products auto + manual exact campaigns. First signal in 3–7 days; trends stable in 2–4 weeks.",
            "Wk 2: Sponsored Display Views retargeting on (no minimum spend; uses 30-day view audience).",
            "Mo 2–3: Organic ranking begins to index off the optimized listing + paid traffic signal — first measurable lift in non-brand impressions by week 8.",
        ],
        success_gate="Verified PDP conversion, attribution, and inventory readiness before accelerating spend.",
    ),
    GrowthPhase(
        id=2,
        key="acceleration",
        label="Acceleration",
        window_label="Months 4–8",
        summary="Defend brand search + open the external-traffic flywheel; first creator wave goes live.",
        channels_added=["off_channel_paid"],
        milestones=[
            "Mo 4: Launch Sponsored Brands on defended brand and proven category terms.",
            "Mo 4–5: Generate Amazon Attribution tags; test Meta and TikTok traffic to Storefront/PDP.",
            "Mo 4: Submit TikTok Shop seller application and begin the first creator outreach wave.",
            "Mo 5–7: Release creator pilots; compare qualified-session and PDP-engagement rates by creative.",
            "Mo 7–8: Reallocate only to traffic sources that clear conversion and inventory gates.",
        ],
        success_gate="Qualified paid traffic meets the 15% TACOS guardrail or has a documented path to it.",
    ),
    GrowthPhase(
        id=3,
        key="scale",
        label="Scale",
        window_label="Months 9–15",
        summary="Layer DSP cold prospecting + scale the creator roster; organic SEO matures.",
        channels_added=["affiliate"],
        milestones=[
            "Mo 9–10: Choose a DSP path only after PPC and PDP conversion clear their gates.",
            "Mo 10–12: Launch controlled prospecting and build durable audience windows.",
            "Mo 11–14: Scale creators from pilot to repeatable cohorts; introduce performance tiers.",
            "Mo 14–15: Compare assisted new-to-brand traffic with the paid-search baseline before expanding spend.",
        ],
        success_gate="Creator and prospecting cohorts show repeatable contribution, not impressions alone.",
    ),
    GrowthPhase(
        id=4,
        key="ltv",
        label="LTV",
        window_label="Months 16–24",
        summary="Compound past-viewer and past-purchaser audiences; approach the competitor benchmark at a sustainable run rate.",
        channels_added=["retargeting"],
        milestones=[
            "Mo 16–18: Validate repeat-buyer and high-intent audience pools before tailored promotions.",
            "Mo 18–21: Layer retargeting across PDP viewers, cart abandoners, and qualified category audiences.",
            "Mo 21–24: Refresh creators and creative, expand profitable audiences, and set the next benchmark.",
        ],
        success_gate="Repeat purchase and retargeting economics support the next growth benchmark.",
    ),
]


# Citations for the timelines above (used by Story / methodology footnote)
PHASE_CITATIONS: list[tuple[str, str]] = [
    ("Amazon Sell — Brand Registry requirements", "https://sell.amazon.com/blog/brand-registry-requirements"),
    ("Amazon Sell — Brand Registry main", "https://sell.amazon.com/brand-registry"),
    ("Trellis — Storefront setup guide", "https://gotrellis.com/resources/blog/amazon-storefront-setup-guide/"),
    ("Helium 10 — Listing optimization guide", "https://www.helium10.com/blog/amazon-listing-optimization-guide/"),
    ("Amazon Ads — First-30-days SP tips", "https://advertising.amazon.com/library/case-studies/tips-for-first-30-days-on-sponsored-products"),
    ("BeBold — How long does Amazon PPC take", "https://www.bebolddigital.com/blog/how-long-does-it-take-for-amazon-ppc-to-work"),
    ("Amazon Ads — SB eligibility", "https://advertising.amazon.com/help/G5DAD7ZM3N639QF4"),
    ("Tinuiti — Sponsored Display ads guide", "https://tinuiti.com/blog/amazon/amazon-sponsored-display-ads-guide/"),
    ("Amazon Ads — Attribution guide", "https://advertising.amazon.com/library/guides/basics-of-amazon-attribution"),
    ("Canopy Mgmt — TikTok Shop eligibility 2026", "https://canopymanagement.com/tiktok-shop-eligibility-what-you-need-to-get-started/"),
    ("Later — Influencer marketing campaign timeline", "https://later.com/blog/timeline-for-influencer-marketing-campaigns/"),
    ("Amazon Ads — DSP", "https://advertising.amazon.com/solutions/products/amazon-dsp"),
    ("Trellis — Amazon DSP cost", "https://gotrellis.com/resources/blog/amazon-dsp-cost/"),
    ("Amazon Sell — Brand-Tailored Promotions", "https://sell.amazon.com/blog/brand-tailored-promotions"),
    ("Amazon Ads — Display purchases remarketing", "https://advertising.amazon.com/library/guides/display-ads-purchases-remarketing"),
]


def _cumulative_active_keys(through_phase: int) -> list[str]:
    """Return all channel keys active through a given phase (cumulative).

    Kept for the funnel SVG, which still wants a binary "lit / not lit" call
    per channel. The session-totals math now uses `cumulative_sessions_at_phase`
    (PR29) so the displayed numbers reflect realistic ramp curves rather than
    a step function.
    """
    keys: list[str] = []
    for phase in PHASES:
        if phase.id <= through_phase:
            keys.extend(phase.channels_added)
    return keys


def cumulative_sessions_at_phase(
    channels: list[GrowthChannel],
    phase_id: int,
) -> int:
    """Sessions delivered by END of `phase_id` across all channels, applying
    each channel's per-phase `ramp_pct_by_phase` curve.

    Single source of truth for the per-phase ramp display and the Story
    markdown. Phase IDs are 1-indexed (1..4).
    """
    if phase_id < 1 or not channels:
        return 0
    idx = min(phase_id, 4) - 1  # tuple is (P1, P2, P3, P4)
    total = 0.0
    for ch in channels:
        ramp = ch.ramp_pct_by_phase[idx] if idx < len(ch.ramp_pct_by_phase) else 1.0
        total += ch.sessions * ramp
    return int(round(total))


@dataclass(frozen=True)
class GrowthPlan:
    current_sessions: int
    current_sessions_known: bool
    goal_sessions: int
    delta_sessions: int
    target_units: int
    cvr_pct: float
    tacos_target_pct: float
    channels: list[GrowthChannel]
    total_monthly_spend: float
    total_sessions_delivered: int
    shortfall_sessions: int
    methodology_lines: list[str]


# ---------------------------------------------------------------------------
# Math
# ---------------------------------------------------------------------------


_SUPPLEMENT_CATEGORY = re.compile(
    r"\b(?:supplements?|vitamins?|probiotics?|nutraceuticals?|softgels?|capsules?|gummies|collagen|creatine|spirulina|protein\s+powder|pre-?workout|fat\s+burners?)\b",
    re.IGNORECASE,
)
_HEALTH_CATEGORY = re.compile(
    r"\bhealth\b|\bpersonal\s+care\b|\bbeauty\b|health\s*(?:&|and)\s*household",
    re.IGNORECASE,
)

_SUPPLEMENT_ON_CHANNEL_CPC = (
    "Sponsored Products / Brands CPC: Pacvue Q1 2026 Health & Household ($2.17 avg; supplements $2.50–$7.00)."
)
_SUPPLEMENT_OFF_CHANNEL_CPC = (
    "Off-channel paid CPC at $0.15 reflects storefront-link traffic optimized for Amazon's external-traffic signal "
    "(lifts organic rank on adjacent keywords), NOT direct-response. Direct-to-PDP supplements CPC is "
    "~$1.20–$1.81 (WordStream 2025 / Digital Applied 2026) and is modeled separately when ROAS-on-the-click is the objective."
)
_NEUTRAL_ON_CHANNEL_CPC = (
    "Sponsored Products / Brands CPC is a planning assumption for the category, "
    "to be replaced with first-party bid data."
)
_NEUTRAL_OFF_CHANNEL_CPC = (
    "Off-channel paid CPC is a planning assumption for storefront-link traffic, "
    "separate from a direct product-page bid."
)


def conversion_rate_methodology(rate: float, *, category: str = "", listing_title: str = "") -> str:
    """CVR source line for the growth methodology.

    The supplement range is only cited when the category (or, if no category
    was given, the listing title) is a supplement. Every other category gets
    an assumed-conversion-rate disclosure instead of that range.
    """
    shown = " ".join(str(category or "").split())
    evidence = shown or " ".join(str(listing_title or "").split())
    if evidence and _SUPPLEMENT_CATEGORY.search(evidence):
        return f"Conversion rate: {rate:.1f}% (form input; supplements typically 7–15% on Amazon)."
    if shown:
        return (
            f"Conversion rate: {rate:.1f}% (assumed conversion rate for this plan, "
            f"not a {shown} benchmark)."
        )
    return f"Conversion rate: {rate:.1f}% (assumed conversion rate, not a category benchmark)."


def category_uses_supplement_cpc(*, category: str = "", listing_title: str = "") -> bool:
    """True when Health & Household or supplement CPC citations apply.

    A named category wins over the listing title, matching the conversion-rate
    rule. There is no apparel or other category CPC source in this repo, so
    everything else is a planning assumption.
    """
    shown = " ".join(str(category or "").split())
    evidence = shown or " ".join(str(listing_title or "").split())
    if not evidence:
        return False
    return bool(_SUPPLEMENT_CATEGORY.search(evidence) or _HEALTH_CATEGORY.search(evidence))


def cpc_methodology_lines(*, category: str = "", listing_title: str = "") -> tuple[str, str]:
    """On-channel and off-channel CPC lines for Sources & methodology.

    Supplement and health categories keep the published Pacvue and WordStream
    citations. Other categories get a neutral planning-assumption line with
    no invented CPC figure or source.
    """
    if category_uses_supplement_cpc(category=category, listing_title=listing_title):
        return _SUPPLEMENT_ON_CHANNEL_CPC, _SUPPLEMENT_OFF_CHANNEL_CPC
    return _NEUTRAL_ON_CHANNEL_CPC, _NEUTRAL_OFF_CHANNEL_CPC


def build_growth_plan(
    *,
    inputs: GrowthPlanInputs,
    target_units: int,
    top3_competitor_avg_sessions: int | None = None,
    category: str = "",
    listing_title: str = "",
) -> GrowthPlan:
    """Compute the full plan from inputs.

    target_units: monthly units sold by the target listing (from Helium 10 Xray
    or hero product enrichment). Used to reverse-engineer current sessions.
    top3_competitor_avg_sessions: optional, used as a fallback goal default
    when neither goal_monthly_sessions nor goal_multiplier are useful.
    """
    cvr = inputs.conversion_rate_pct / 100.0
    if cvr <= 0:
        cvr = DEFAULT_CONVERSION_RATE_PCT / 100.0

    current_sessions = int(round(target_units / cvr)) if target_units > 0 else 0

    if inputs.goal_monthly_sessions and inputs.goal_monthly_sessions > 0:
        goal_sessions = int(inputs.goal_monthly_sessions)
    elif top3_competitor_avg_sessions and top3_competitor_avg_sessions > current_sessions:
        goal_sessions = int(top3_competitor_avg_sessions)
    else:
        goal_sessions = int(round(current_sessions * inputs.goal_multiplier))

    delta_sessions = max(0, goal_sessions - current_sessions)

    supplement_cpc = category_uses_supplement_cpc(category=category, listing_title=listing_title)
    on_channel_cpc_line, off_channel_cpc_line = cpc_methodology_lines(
        category=category,
        listing_title=listing_title,
    )
    channels = [
        _build_organic_channel(inputs, delta_sessions),
        _build_on_channel_paid_channel(inputs, delta_sessions, supplement_or_health=supplement_cpc),
        _build_off_channel_paid_channel(inputs, delta_sessions),
        _build_affiliate_channel(inputs, delta_sessions, cvr),
        _build_retargeting_channel(inputs, delta_sessions, cvr, current_sessions),
    ]

    total_monthly_spend = sum(c.monthly_cost for c in channels)
    total_sessions_delivered = sum(c.sessions for c in channels)
    shortfall_sessions = max(0, delta_sessions - total_sessions_delivered)

    methodology_lines = [
        conversion_rate_methodology(
            inputs.conversion_rate_pct,
            category=category,
            listing_title=listing_title,
        ),
        on_channel_cpc_line,
        off_channel_cpc_line,
        "DSP CPM: Sequence Commerce / Amazon Ads 2026 ($5–$25 typical).",
        "Retargeting CTR lift, ROAS: Sequence Commerce 2026; Tinuiti Q1 2026 Digital Ads Benchmark.",
        "TikTok Shop creator commission: Shortform Nation 2026 (US average 13%).",
        "Per-video impressions, shoppable CTR, repeat-purchase CVR multiplier, and Brand-Tailored promo redemption are "
        "directional starters; calibrate with first-party data after the first 30 days.",
    ]

    return GrowthPlan(
        current_sessions=current_sessions,
        current_sessions_known=target_units > 0,
        goal_sessions=goal_sessions,
        delta_sessions=delta_sessions,
        target_units=target_units,
        cvr_pct=inputs.conversion_rate_pct,
        tacos_target_pct=inputs.tacos_target_pct,
        channels=channels,
        total_monthly_spend=total_monthly_spend,
        total_sessions_delivered=total_sessions_delivered,
        shortfall_sessions=shortfall_sessions,
        methodology_lines=methodology_lines,
    )


def _alloc(delta: int, mix_pct: float) -> int:
    return int(round(delta * mix_pct / 100.0))


def _channel_outcome(sessions: int, cvr: float, aov: float, cvr_mult: float = 1.0) -> tuple[int, float]:
    """Compute (expected_units, expected_revenue) for a channel given its sessions.
    `cvr_mult` lets specific channels (off-channel storefront drag, retargeting lift)
    deviate from the baseline CVR without changing the math elsewhere.
    """
    units = int(round(sessions * cvr * cvr_mult))
    revenue = units * max(aov, 0.0)
    return units, revenue


def _build_organic_channel(inputs: GrowthPlanInputs, delta: int) -> GrowthChannel:
    sessions = _alloc(delta, inputs.mix_organic)
    aov = inputs.average_order_value or 0.0
    cvr = max(inputs.conversion_rate_pct / 100.0, 0.001)
    units, revenue = _channel_outcome(sessions, cvr, aov)
    return GrowthChannel(
        key="organic",
        label="Organic",
        mix_pct=inputs.mix_organic,
        sessions=sessions,
        monthly_cost=0.0,
        detail="SEO listing optimization; 60–90 day ramp",
        source_label="No paid spend — investment in title/bullet/imagery work",
        first_active_phase=1,
        campaign_description=(
            "Listing optimization (title, bullets, A+ content), brand story refresh, "
            "indexed-keyword expansion, and Q&A injection. SEO investment, no paid spend."
        ),
        strategic_why=(
            "Compounding equity. Every organic session won here is sticky and "
            "reduces ACoS pressure on every other paid channel. Expect 60–90 day ramp."
        ),
        expected_units=units,
        expected_revenue=revenue,
        # 60–90 day ramp; compounds with external traffic from Phase 2.
        # Source: Helium 10 listing-optimization guide; BeBold PPC ramp-up.
        # Curves are stretched to match the 24-month phase timeline.
        # (was 4-month). Organic SEO compounds across 6–12 mo for
        # category-leader scale, not a 4-month sprint.
        # P1 (M1-3): listing optimization + initial indexing → 5%
        # P2 (M3-6): external traffic begins reinforcing organic → 25%
        # P3 (M6-9): SEO matures, compounds with off-channel → 60%
        # P4 (M9-12): full equity, top-of-fold rankings → 100%
        ramp_pct_by_phase=(0.06, 0.28, 0.65, 1.00),
    )


def _build_on_channel_paid_channel(
    inputs: GrowthPlanInputs,
    delta: int,
    *,
    supplement_or_health: bool = False,
) -> GrowthChannel:
    sessions = _alloc(delta, inputs.mix_on_channel_paid)
    cost = sessions * inputs.on_channel_cpc
    aov = inputs.average_order_value or 0.0
    cvr = max(inputs.conversion_rate_pct / 100.0, 0.001)
    units, revenue = _channel_outcome(sessions, cvr, aov)
    return GrowthChannel(
        key="on_channel_paid",
        label="On-channel paid (SP / SB / DSP cold)",
        mix_pct=inputs.mix_on_channel_paid,
        sessions=sessions,
        monthly_cost=cost,
        detail=f"@ ${inputs.on_channel_cpc:,.2f} CPC",
        source_label=(
            "Source: Pacvue Q1 2026 Health & Household"
            if supplement_or_health
            else "Planning assumption. No category CPC benchmark is applied."
        ),
        first_active_phase=1,
        campaign_description=(
            f"Sponsored Products on top-30 niche keywords @ ${inputs.on_channel_cpc:,.2f} CPC, "
            "Sponsored Brands defending the brand search term, Sponsored Display "
            "retargeting cart abandoners. Lower-funnel intent."
        ),
        strategic_why=(
            "Captures in-market buyers searching today — fastest channel to convert. "
            "Defends brand search from competitor conquesting."
        ),
        expected_units=units,
        expected_revenue=revenue,
        # First signal 3–7 days; trends stable in 2–4 weeks (Wk 2 launch).
        # Source: Amazon Ads first-30-days SP tips; Pacvue Q1 2026.
        # PR48: on-channel paid is fastest to stabilize but still needs
        # bid optimization across multiple search-volume cycles. P1 hits
        # 30% (initial campaigns running), P2 60%, P3 85%, full at P4.
        ramp_pct_by_phase=(0.35, 0.72, 0.92, 1.00),
    )


def _build_off_channel_paid_channel(inputs: GrowthPlanInputs, delta: int) -> GrowthChannel:
    sessions = _alloc(delta, inputs.mix_off_channel_paid)
    cost = sessions * inputs.off_channel_cpc
    aov = inputs.average_order_value or 0.0
    cvr = max(inputs.conversion_rate_pct / 100.0, 0.001)
    # Off-channel storefront-link traffic converts at a slight drag vs cold paid
    # because the engagement ask is lighter (storefront before PDP).
    units, revenue = _channel_outcome(sessions, cvr, aov, cvr_mult=inputs.tiktok_to_amazon_cvr_uplift)
    return GrowthChannel(
        key="off_channel_paid",
        label="Off-channel paid (Meta / TikTok storefront-link)",
        mix_pct=inputs.mix_off_channel_paid,
        sessions=sessions,
        monthly_cost=cost,
        detail=f"@ ${inputs.off_channel_cpc:,.2f} CPC, routed to storefront for Amazon external-traffic signal",
        source_label="Anata storefront-link strategy (see methodology footnote)",
        first_active_phase=2,
        campaign_description=(
            f"Meta and TikTok video ads driving to the brand's Amazon storefront @ "
            f"~${inputs.off_channel_cpc:,.2f} CPC. Lightweight engagement ask keeps "
            "click cost low. Optimized for traffic volume + acceptable CTR, not direct ROAS."
        ),
        strategic_why=(
            "Amazon's algorithm rewards external-traffic signal with stronger organic "
            "rank on adjacent keywords. The flywheel compounds with #1 (Organic). "
            "Direct conversions are a bonus, not the goal."
        ),
        expected_units=units,
        expected_revenue=revenue,
        # Launches Wk 3–4 (P2); storefront-link traffic stabilizes fast.
        # Source: Amazon Attribution guide; Digital Applied 2026.
        # PR48: off-channel paid (Meta/TikTok Ads) launches in P2, ramps
        # through P3 as creative testing matures, full at P4.
        ramp_pct_by_phase=(0.0, 0.25, 0.72, 1.00),
    )


def _build_affiliate_channel(
    inputs: GrowthPlanInputs,
    delta: int,
    cvr: float,
) -> GrowthChannel:
    sessions = _alloc(delta, inputs.mix_affiliate)
    if sessions <= 0:
        return GrowthChannel(
            key="affiliate",
            label="Affiliate (TikTok creators)",
            mix_pct=inputs.mix_affiliate,
            sessions=0,
            monthly_cost=0.0,
            detail="Skipped — mix set to 0%",
            source_label="Directional — calibrate with first-party data",
            is_directional=True,
        )

    shoppable_ctr = max(inputs.shoppable_ctr_pct, 0.01) / 100.0
    required_impressions = sessions / shoppable_ctr
    required_videos = math.ceil(
        required_impressions / max(inputs.avg_impressions_per_video, 1)
    )

    units_from_affiliate = sessions * cvr * inputs.tiktok_to_amazon_cvr_uplift
    aov = inputs.average_order_value or 0.0

    unit_economics_cost = units_from_affiliate * (
        inputs.cogs_per_unit
        + inputs.shipping_per_unit
        + aov * inputs.tiktok_platform_commission_pct / 100.0
        + aov * inputs.creator_commission_pct / 100.0
    )
    flat_fee_cost = required_videos * inputs.hybrid_flat_fee_per_video
    total_cost = unit_economics_cost + flat_fee_cost

    detail = (
        f"{required_videos} videos × {inputs.avg_impressions_per_video:,} imps × "
        f"{inputs.shoppable_ctr_pct:.1f}% CTR → ~{int(round(units_from_affiliate)):,} units"
    )
    affiliate_revenue = int(round(units_from_affiliate)) * aov
    return GrowthChannel(
        key="affiliate",
        label="Affiliate (TikTok creators)",
        mix_pct=inputs.mix_affiliate,
        sessions=sessions,
        monthly_cost=total_cost,
        detail=detail,
        source_label="Directional — calibrate with first-party data",
        first_active_phase=3,
        campaign_description=(
            f"{required_videos} mid-tier TikTok creators per month (10K–100K followers), "
            "shoppable affiliate links direct to PDP. Hybrid model: "
            f"{inputs.creator_commission_pct:.0f}% creator commission + "
            f"{inputs.tiktok_platform_commission_pct:.0f}% TikTok Shop platform fee on each sale, "
            f"plus COGS + shipping per unit."
        ),
        strategic_why=(
            "Creator-driven social proof at lower CAC than paid. Trust signal "
            "compounds — prospect trust transfers to brand without buying-intent "
            "fatigue. Calibrate impressions and CTR against first 30 days of real data."
        ),
        expected_units=int(round(units_from_affiliate)),
        expected_revenue=affiliate_revenue,
        is_directional=True,
        # 4–6 weeks before videos go live; roster scales W11–14 (P3) toward
        # full slate by P4. Source: Later influencer-campaign timeline;
        # Canopy Mgmt TikTok Shop eligibility 2026.
        # PR48: affiliate/creator program. Outreach starts in P2 (M3),
        # first videos go live mid-P2 (M4-5), roster scales through P3,
        # mature program by P4. Even at P3 only 30% of steady-state
        # because creator-driven sessions take time to compound.
        ramp_pct_by_phase=(0.0, 0.06, 0.38, 1.00),
    )


def _build_retargeting_channel(
    inputs: GrowthPlanInputs,
    delta: int,
    cvr: float,
    current_sessions: int,
) -> GrowthChannel:
    sessions = _alloc(delta, inputs.mix_retargeting)
    if sessions <= 0:
        return GrowthChannel(
            key="retargeting",
            label="Retargeting / LTV (DSP retargeting + Brand Tailored)",
            mix_pct=inputs.mix_retargeting,
            sessions=0,
            monthly_cost=0.0,
            detail="Mix set to 0% — channel skipped",
            source_label="Directional — calibrate with first-party data",
            is_directional=True,
        )

    # When current_sessions is 0 (target units unknown — e.g., user didn't
    # upload Target Xray CSV and Amazon's public page doesn't expose units),
    # we still allocate sessions to retargeting from the delta_sessions pool.
    # The audience-math just uses `sessions` as a proxy for the future
    # eligible audience after the first 30 days of paid + organic acquisition.
    audience_basis = current_sessions if current_sessions > 0 else sessions
    audience_basis_note = (
        ""
        if current_sessions > 0
        else " (basis: projected post-30-day acquisition; calibrate after first month)"
    )

    eligible_audience = audience_basis * (inputs.audience_window_days / 30.0)
    impressions = eligible_audience * inputs.frequency_cap
    spend = impressions / 1000.0 * inputs.dsp_retargeting_cpm
    returning_sessions = impressions * inputs.retargeting_ctr_pct / 100.0
    repeat_units = returning_sessions * cvr * inputs.repeat_cvr_multiplier
    btp_redemptions = eligible_audience * inputs.btp_redemption_pct / 100.0

    detail = (
        f"audience ~{int(round(eligible_audience)):,} × {inputs.frequency_cap} freq → "
        f"~{int(round(returning_sessions)):,} returning sessions, ~{int(round(repeat_units)):,} repeat units, "
        f"~{int(round(btp_redemptions)):,} BTP redemptions @ ${inputs.dsp_retargeting_cpm:.2f} CPM"
        f"{audience_basis_note}"
    )
    aov = inputs.average_order_value or 0.0
    retarget_revenue = int(round(repeat_units)) * aov
    return GrowthChannel(
        key="retargeting",
        label="Retargeting / LTV (DSP retargeting + Brand Tailored)",
        mix_pct=inputs.mix_retargeting,
        sessions=sessions,
        monthly_cost=spend,
        detail=detail,
        source_label="Repeat CVR + BTP redemption are directional; calibrate with first-party data",
        first_active_phase=4,
        campaign_description=(
            f"Amazon DSP retargeting past-{inputs.audience_window_days}-day PDP viewers, "
            f"frequency cap {inputs.frequency_cap} @ ${inputs.dsp_retargeting_cpm:.2f} CPM. "
            "Brand Tailored Promotions to past purchasers. Sponsored Display Product "
            "Retargeting audiences for cart-abandoners and category browsers."
        ),
        strategic_why=(
            f"Past viewers convert {inputs.repeat_cvr_multiplier:.1f}× higher than cold "
            "traffic — cheapest CAC in the mix. Compounds the harder you push the top "
            "of the funnel: every new session today seeds tomorrow's retargeting pool."
        ),
        expected_units=int(round(repeat_units)),
        expected_revenue=retarget_revenue,
        is_directional=True,
        # Requires ≥1,000-customer audience pool (BTP eligibility) — only
        # accumulates after months of upstream traffic. Comes online in P4.
        # Source: Amazon Sell Brand-Tailored Promotions; Sequence Commerce 2026.
        # PR48: retargeting requires ≥6 mo of upstream traffic to build
        # the BTP-eligible audience pool (≥1,000 customers). Doesn't
        # turn on at all until P4.
        ramp_pct_by_phase=(0.0, 0.0, 0.0, 1.00),
    )


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------


def _money(value: float) -> str:
    if abs(value) >= 1000:
        return f"${value:,.0f}"
    return f"${value:,.2f}"




def _render_growth_ramp(plan: GrowthPlan, *, launch_mode: bool = False) -> str:
    """Print-friendly per-phase ramp showing how sessions accumulate from
    `current_sessions` to `goal_sessions` as channels come online phase by
    phase. Each step shows: phase label, channels NEW this phase, cumulative
    sessions delivered, % of the way to goal.

    PR55: this is now the SOLE per-phase visualization in the Growth Plan
    section (the tabbed funnel was removed). One ramp, no duplication."""
    if plan.delta_sessions <= 0 or not plan.channels:
        return ""

    label_map = {
        "organic": "Organic",
        "on_channel_paid": "On-channel paid",
        "off_channel_paid": "Off-channel paid",
        "affiliate": "Affiliate",
        "retargeting": "Retargeting",
    }
    current = max(0, plan.current_sessions)
    goal = max(plan.goal_sessions, current + 1)  # avoid div by zero

    # PR32: ramp renderer now emits the design's flat class names
    # (`.ramp` / `.ramp-step` / `.bar`) so the deck.css styles apply directly.
    # Starting point is the "Today" tile — current sessions, 0% added.
    steps_html: list[str] = []
    today_pct = (
        int(round(min(100.0, (current / goal) * 100.0)))
        if goal and plan.current_sessions_known
        else 0
    )
    today_value = f"{current:,}" if plan.current_sessions_known else "Unknown"
    if plan.current_sessions_known:
        today_delta = "starting point"
    elif launch_mode:
        today_delta = "launch baseline"
    else:
        today_delta = "Seller Central data needed"
    steps_html.append(
        "<li class='ramp-step is-today'>"
        "<span class='num'>Today</span>"
        "<span class='name'>Baseline</span>"
        "<span class='window'>Current state</span>"
        f"<span class='sessions'>{today_value}</span>"
        f"<span class='delta'>{today_delta}</span>"
        f"<div class='bar'><span style='width:{today_pct}%'></span></div>"
        f"<span class='pct'>{f'{today_pct}% of goal' if plan.current_sessions_known else 'baseline not verified'}</span>"
        "</li>"
    )

    # PR29: realistic per-phase ramp — apply each channel's ramp_pct_by_phase
    # curve so phase-end totals reflect what's actually deliverable, not the
    # at-goal step function. Track the previous phase's cumulative so we can
    # show the ADDED-this-phase delta cleanly.
    previous_cumulative = current
    for phase in PHASES:
        ramped_added = cumulative_sessions_at_phase(plan.channels, phase.id)
        cumulative_total = current + ramped_added
        added_this_phase = max(0, cumulative_total - previous_cumulative)
        pct_of_goal = min(100.0, (cumulative_total / goal) * 100.0) if goal else 0.0
        added_labels = ", ".join(
            label_map.get(k, k) for k in phase.channels_added
        ) or "—"
        channel_pills = "".join(
            f"<span class='ch-pill'>{html.escape(label_map.get(k, k))}</span>"
            for k in phase.channels_added
        )
        steps_html.append(
            "<li class='ramp-step'>"
            f"<span class='num'>Phase {phase.id}</span>"
            f"<span class='name'>{html.escape(phase.label)}</span>"
            f"<span class='window'>{html.escape(phase.window_label)}</span>"
            f"<span class='sessions'>{cumulative_total:,}</span>"
            f"<span class='delta'>+{added_this_phase:,} this phase</span>"
            f"<div class='bar'><span style='width:{pct_of_goal:.1f}%'></span></div>"
            f"<span class='pct'>{pct_of_goal:.0f}% of goal</span>"
            f"<div class='channels'>{channel_pills}</div>"
            "</li>"
        )
        previous_cumulative = cumulative_total

    return (
        "<h3 class='gp-section-h'>Growth path — how sessions ramp from today to goal"
        "<span class='desc'>End-of-phase steady state · 5 channels</span>"
        "</h3>"
        f"<ul class='ramp' style='list-style:none;margin:0;padding:0'>{''.join(steps_html)}</ul>"
    )


def _render_phase_execution(plan: GrowthPlan) -> str:
    """Show the actions and per-channel traffic target for every phase."""
    channel_by_key = {channel.key: channel for channel in plan.channels}
    panels: list[str] = []
    for phase in PHASES:
        idx = phase.id - 1
        traffic_rows: list[str] = []
        for channel in plan.channels:
            ramp = channel.ramp_pct_by_phase[idx]
            sessions = int(round(channel.sessions * ramp))
            if sessions <= 0:
                continue
            traffic_rows.append(
                "<li>"
                f"<span>{html.escape(channel.label)}</span>"
                f"<strong>{sessions:,} sessions/mo</strong>"
                "</li>"
            )
        actions = "".join(
            f"<li>{html.escape(action)}</li>" for action in phase.milestones
        )
        newly_active = ", ".join(
            channel_by_key[key].label for key in phase.channels_added if key in channel_by_key
        )
        panels.append(
            "<article class='phase-plan'>"
            f"<div class='phase-plan-head'><div><span>Phase {phase.id}</span>"
            f"<h4>{html.escape(phase.label)}</h4></div>"
            f"<strong>{html.escape(phase.window_label)}</strong></div>"
            f"<p>{html.escape(phase.summary)}</p>"
            f"<div class='phase-new'>New emphasis: {html.escape(newly_active or 'Optimization')}</div>"
            "<h5>Actions</h5>"
            f"<ul class='phase-actions'>{actions}</ul>"
            "<h5>End-of-phase monthly run rate by channel</h5>"
            f"<ul class='phase-traffic'>{''.join(traffic_rows)}</ul>"
            f"<div class='phase-new'><strong>Advance when:</strong> {html.escape(phase.success_gate)}</div>"
            "</article>"
        )
    return (
        "<h3 class='gp-section-h'>Phase execution — actions and traffic targets"
        "<span class='desc'>Up to 24 months · channel-specific maturity curves</span></h3>"
        f"<div class='phase-plan-grid'>{''.join(panels)}</div>"
    )


def render_growth_plan_section(
    plan: GrowthPlan,
    *,
    target_brand: str,
    target_aov: float = 0.0,
    launch_mode: bool = False,
    amazon_status: str = "",
) -> str:
    """Emit the HTML for the single 'Growth plan synopsis' slide."""
    # PR55: shorter caption — the original packed three concepts (units→CVR
    # derivation, market benchmark source, channel routing) into one
    # sentence and prospects had to parse it twice. The KPI strip below
    # already shows the math chain, so the caption just states the goal.
    if plan.delta_sessions <= 0 and plan.current_sessions_known:
        gap_caption = (
            f"{html.escape(target_brand)} is already at or above the goal "
            f"({plan.current_sessions:,} sessions vs goal of {plan.goal_sessions:,})."
        )
    elif plan.current_sessions_known:
        gap_caption = (
            f"{html.escape(target_brand)} needs +{plan.delta_sessions:,} monthly sessions "
            f"across up to 24 months and 5 channels to reach the competitor benchmark."
        )
    elif launch_mode and amazon_status == "absent":
        gap_caption = (
            f"There is no Amazon session baseline for {html.escape(target_brand)}. "
            "The plan below is a market-entry scenario, not a record of existing marketplace sales."
        )
    elif launch_mode:
        gap_caption = (
            f"The session baseline for {html.escape(target_brand)} is not confirmed, "
            "so this plan is a scenario rather than a record of current sales."
        )
    else:
        gap_caption = (
            f"The current session baseline for {html.escape(target_brand)} is unknown. "
            "The plan below is a scenario target; confirm Seller Central sessions before approving spend."
        )

    # PR32: KPI strip uses the redesign's `.gp-kpis` / `.gp-kpi` classes
    # (sand-tinted tiles; the delta tile gets a sky-tinted variant).
    # PR55: clarity pass — "Sessions delta" → "Sessions to add" (no
    # engineering jargon for prospects), the goal subtitle drops
    # "phase-4 steady state" for "end-state · month 24" (timeline is
    # now in the headline, not buried in the ramp section below).
    current_sessions_card = (
        f"<p class='val'>{plan.current_sessions:,}</p>"
        f"<p class='sub'>= {plan.target_units:,} units ÷ {plan.cvr_pct:.1f}% CVR</p>"
        if plan.current_sessions_known
        else (
            "<p class='sub'>No confirmed Amazon session baseline yet.</p>"
            if launch_mode
            else "<p class='sub'>Seller Central sessions are not confirmed yet.</p>"
        )
    )
    kpi_strip = (
        "<div class='gp-kpis'>"
        "<div class='gp-kpi'>"
        "<p class='lab'>Current sessions</p>"
        f"{current_sessions_card}"
        "</div>"
        "<div class='gp-kpi'>"
        "<p class='lab'>Goal sessions</p>"
        f"<p class='val'>{plan.goal_sessions:,}</p>"
        "<p class='sub'>competitor benchmark · by month 24</p>"
        "</div>"
        "<div class='gp-kpi delta'>"
        "<p class='lab'>Sessions to add</p>"
        f"<p class='val'>+{plan.delta_sessions:,}</p>"
        "<p class='sub'>over up to 24 months · 5 channels</p>"
        "</div>"
        "</div>"
    )

    # PR55: build channel_key → "Activates: <phase window>" badge so each
    # channel card shows WHEN the channel comes online. Without this, the
    # cards read as if everything turns on simultaneously, contradicting
    # the ramp tiles above.
    activation_by_channel: dict[str, str] = {}
    for phase in PHASES:
        for ch_key in phase.channels_added:
            activation_by_channel[ch_key] = phase.window_label

    cards_html = "".join(
        _render_channel_card(ch, activation_window=activation_by_channel.get(ch.key, ""))
        for ch in plan.channels
    )

    paid_media_spend = sum(
        channel.monthly_cost
        for channel in plan.channels
        if channel.key in {"on_channel_paid", "off_channel_paid", "retargeting"}
    )
    non_media_cost = max(0.0, plan.total_monthly_spend - paid_media_spend)
    if plan.shortfall_sessions > 0:
        shortfall_html = (
            f"<div class='growth-shortfall'>Channel mix delivers "
            f"{plan.total_sessions_delivered:,} sessions; goal needs {plan.delta_sessions:,}. "
            f"Shortfall: {plan.shortfall_sessions:,}. Increase mix or budget.</div>"
        )
    else:
        shortfall_html = ""

    methodology_lis = "".join(
        f"<li>{html.escape(line)}</li>" for line in plan.methodology_lines
    )

    # PR28/PR55: the per-phase ramp tiles are the single visualization of
    # how sessions accumulate from current → goal as channels activate.
    # PR55 removed the tabbed funnel (sessions → PDP → units → revenue)
    # because it duplicated the ramp + channel cards and was
    # interactive-only (didn't help the print path). PR56 then deleted
    # the orphaned `_render_funnel_*` helpers entirely (see git history
    # if you ever want them back).
    ramp_html = _render_growth_ramp(plan, launch_mode=launch_mode)
    phase_execution_html = _render_phase_execution(plan)

    # PR32: spend-summary strip at the bottom — replaces the simpler
    # `growth-summary` row with a 4-tile gradient strip per the design.
    # PR55: tiles now show ABSOLUTE end-state values (current + delivered),
    # not just the incremental delta. Previous version labeled the delta as
    # "Total monthly sessions" which read as the end-state to prospects —
    # one early deck showed 69k on the tile when steady-state was actually 108k
    # (current 39k + delivered 69k). The honest read is the absolute number.
    steady_state_sessions = plan.current_sessions + plan.total_sessions_delivered
    expected_units_steady = int(round(steady_state_sessions * (plan.cvr_pct / 100.0)))
    expected_revenue_steady = expected_units_steady * max(target_aov, 0.0)
    tacos_target_pct = plan.tacos_target_pct
    supported_media_budget = expected_revenue_steady * tacos_target_pct / 100.0
    implied_tacos_pct = (
        paid_media_spend / expected_revenue_steady * 100.0
        if expected_revenue_steady > 0
        else 0.0
    )
    economics_warning = ""
    if paid_media_spend > supported_media_budget and expected_revenue_steady > 0:
        economics_warning = (
            "<div class='growth-shortfall'><strong>Economics check:</strong> "
            f"the full traffic plan requires {_money(paid_media_spend)} in paid media, "
            f"or {implied_tacos_pct:.1f}% of modeled revenue. At a {tacos_target_pct:.0f}% TACOS "
            f"target, the supportable media budget is {_money(supported_media_budget)}. "
            "Treat the session goal as the benchmark gap—not an approved spend plan—until "
            "price, conversion rate, and channel CPCs produce supportable economics.</div>"
        )
    spend_items = ""
    if paid_media_spend > 0:
        spend_items += (
            f"<div class='item'><div class='lab'>Paid media needed for full traffic gap</div><div class='val'>{_money(paid_media_spend)}</div></div>"
        )
    if expected_revenue_steady > 0:
        spend_items += (
            f"<div class='item'><div class='lab'>Steady-state monthly revenue</div><div class='val'>{_money(expected_revenue_steady)}</div></div>"
            f"<div class='item'><div class='lab'>Implied TACOS</div><div class='val'>{implied_tacos_pct:.1f}%</div></div>"
            f"<div class='item'><div class='lab'>{tacos_target_pct:.0f}% TACOS media budget</div><div class='val'>{_money(supported_media_budget)}</div></div>"
        )
    affiliate_note = (
        f"<p class='caption' style='margin-top:8px'>Affiliate fulfillment and commission costs ({_money(non_media_cost)}) are tracked separately and are not included in TACOS.</p>"
        if non_media_cost > 0
        else ""
    )
    session_caption = (
        f"<p class='caption' style='margin-top:8px'>Steady-state monthly sessions: {steady_state_sessions:,}.</p>"
    )
    spend_box = f"<div class='spend-summary'>{spend_items}</div>" if spend_items else ""
    spend_summary = spend_box + session_caption + affiliate_note

    return f"""
    <section class="slide growth-plan-slide">
      <header class="slide-head">
        <div class="heading-stack">
          <p class="eyebrow">Growth plan synopsis</p>
          <h2 class="slide-title">Closing the gap</h2>
        </div>
        <p class="caption">{gap_caption}</p>
        <p class="caption" data-model-note="directional">{html.escape(DIRECTIONAL_ESTIMATES_NOTE)}</p>
      </header>
      {kpi_strip}
      {ramp_html}
      {phase_execution_html}
      <h3 class="gp-section-h">Channel mix — what gets activated, when
        <span class="desc">5 channels · color-coded by phase</span>
      </h3>
      <div class="channel-grid">{cards_html}</div>
      {spend_summary}
      {economics_warning}
      {shortfall_html}
      <details class="methodology">
        <summary>Sources &amp; methodology</summary>
        <ul style='margin-top:8px'>{methodology_lis}</ul>
      </details>
    </section>
    """


def _render_channel_card(channel: GrowthChannel, *, activation_window: str = "") -> str:
    """PR32: emit class names that match `deck.css` (.channel-card.organic /
    .on_paid / .off_paid / .affiliate / .retargeting). Inner sub-elements use
    the design's flat class names (`.head`, `.mix`, `.cost`, `.outcome`,
    `.block-h`).

    PR55: `activation_window` is the human-readable phase window when this
    channel comes online (e.g. "Months 3–6") — shown as a badge under the
    title so the reader can cross-reference the ramp tiles above.

    Channel `key` comes from the data model as e.g. "on_channel_paid", but
    the design's CSS uses shorthand "on_paid" for the left-border accent
    color. Map both forms here so the colors apply correctly."""
    css_key_map = {
        "organic": "organic",
        "on_channel_paid": "on_paid",
        "off_channel_paid": "off_paid",
        "affiliate": "affiliate",
        "retargeting": "retargeting",
    }
    css_key = css_key_map.get(channel.key, channel.key)

    directional_badge = (
        "<small class='directional'>Directional — calibrate with first-party data</small>"
        if channel.is_directional
        else ""
    )
    if channel.key == "organic":
        cost_text = "SEO investment, no paid spend"
    elif channel.monthly_cost > 0:
        cost_text = f"{_money(channel.monthly_cost)} / month"
    else:
        cost_text = "No paid spend in this scenario"

    # Outcome line: sessions → units → revenue
    if channel.expected_revenue > 0:
        outcome_line = (
            f"<div class='outcome'>"
            f"<strong>{channel.sessions:,}</strong> sessions · "
            f"<strong>{channel.expected_units:,}</strong> units · "
            f"<strong>{_money(channel.expected_revenue)}</strong>/mo"
            f"</div>"
        )
    else:
        outcome_line = f"<div class='outcome'><strong>{channel.sessions:,}</strong> sessions</div>"

    campaign_block = (
        f"<span class='block-h'>Campaign</span>"
        f"<p>{html.escape(channel.campaign_description)}</p>"
        if channel.campaign_description
        else ""
    )
    why_block = (
        f"<span class='block-h'>Why</span>"
        f"<p>{html.escape(channel.strategic_why)}</p>"
        if channel.strategic_why
        else ""
    )

    # PR55: phase-activation badge — sits under the title row so it reads as
    # part of the channel identity, not a stray label. Hidden when no
    # window is available (e.g. caller passed empty string).
    activation_badge = (
        f"<div class='activation'>{html.escape(activation_window)}</div>"
        if activation_window
        else ""
    )

    return (
        f"<article class='channel-card {html.escape(css_key)}'>"
        f"<div class='head'>"
        f"<h4>{html.escape(channel.label)}</h4>"
        f"<span class='mix'>{channel.mix_pct:.0f}% mix</span>"
        f"</div>"
        f"{activation_badge}"
        f"<div class='cost'>{html.escape(cost_text)}</div>"
        f"{outcome_line}"
        f"{campaign_block}"
        f"{why_block}"
        f"{directional_badge}"
        f"</article>"
    )


# ---------------------------------------------------------------------------
# Form-input parser (dict → GrowthPlanInputs)
# ---------------------------------------------------------------------------


def parse_growth_plan_inputs(form: dict[str, Any]) -> GrowthPlanInputs:
    """Build a GrowthPlanInputs from raw form values. Tolerates missing keys
    (defaults apply) and string-typed numeric values."""

    def _f(key: str, default: float) -> float:
        v = form.get(key)
        if v is None or v == "":
            return default
        try:
            return float(v)
        except (TypeError, ValueError):
            return default

    def _i(key: str, default: int) -> int:
        v = form.get(key)
        if v is None or v == "":
            return default
        try:
            return int(float(v))
        except (TypeError, ValueError):
            return default

    def _i_or_none(key: str) -> int | None:
        v = form.get(key)
        if v is None or v == "":
            return None
        try:
            n = int(float(v))
            return n if n > 0 else None
        except (TypeError, ValueError):
            return None

    def _f_or_none(key: str) -> float | None:
        v = form.get(key)
        if v is None or v == "":
            return None
        try:
            return float(v)
        except (TypeError, ValueError):
            return None

    return GrowthPlanInputs(
        conversion_rate_pct=_f("growth_cvr_pct", DEFAULT_CONVERSION_RATE_PCT),
        goal_monthly_sessions=_i_or_none("growth_goal_sessions"),
        goal_multiplier=_f("growth_goal_multiplier", DEFAULT_GOAL_MULTIPLIER),
        average_order_value=_f_or_none("growth_aov"),
        tacos_target_pct=_f("growth_tacos_target_pct", DEFAULT_TACOS_TARGET_PCT),
        mix_organic=_f("growth_mix_organic", DEFAULT_MIX["organic"]),
        mix_on_channel_paid=_f("growth_mix_on_channel_paid", DEFAULT_MIX["on_channel_paid"]),
        mix_off_channel_paid=_f("growth_mix_off_channel_paid", DEFAULT_MIX["off_channel_paid"]),
        mix_affiliate=_f("growth_mix_affiliate", DEFAULT_MIX["affiliate"]),
        mix_retargeting=_f("growth_mix_retargeting", DEFAULT_MIX["retargeting"]),
        on_channel_cpc=_f("growth_on_channel_cpc", DEFAULT_ON_CHANNEL_CPC),
        off_channel_cpc=_f("growth_off_channel_cpc", DEFAULT_OFF_CHANNEL_CPC),
        dsp_prospecting_cpm=_f("growth_dsp_prospecting_cpm", DEFAULT_DSP_PROSPECTING_CPM),
        dsp_retargeting_cpm=_f("growth_dsp_retargeting_cpm", DEFAULT_DSP_RETARGETING_CPM),
        retargeting_ctr_pct=_f(
            "growth_retargeting_ctr_pct",
            DEFAULT_DSP_AVG_CTR_PCT * DEFAULT_RETARGETING_CTR_MULTIPLIER,
        ),
        videos_per_month=_i("growth_videos_per_month", DEFAULT_VIDEOS_PER_MONTH),
        avg_impressions_per_video=_i(
            "growth_avg_impressions_per_video", DEFAULT_AVG_IMPRESSIONS_PER_VIDEO
        ),
        shoppable_ctr_pct=_f("growth_shoppable_ctr_pct", DEFAULT_SHOPPABLE_CTR_PCT),
        tiktok_platform_commission_pct=_f(
            "growth_tiktok_platform_commission_pct", DEFAULT_TIKTOK_PLATFORM_COMMISSION_PCT
        ),
        creator_commission_pct=_f("growth_creator_commission_pct", DEFAULT_CREATOR_COMMISSION_PCT),
        hybrid_flat_fee_per_video=_f(
            "growth_hybrid_flat_fee_per_video", DEFAULT_HYBRID_FLAT_FEE_PER_VIDEO
        ),
        cogs_per_unit=_f("growth_cogs_per_unit", 0.0),
        shipping_per_unit=_f("growth_shipping_per_unit", 0.0),
        tiktok_to_amazon_cvr_uplift=_f(
            "growth_tiktok_to_amazon_cvr_uplift", DEFAULT_TIKTOK_TO_AMAZON_CVR_UPLIFT
        ),
        audience_window_days=_i("growth_audience_window_days", DEFAULT_AUDIENCE_WINDOW_DAYS),
        frequency_cap=_i("growth_frequency_cap", DEFAULT_FREQUENCY_CAP),
        repeat_cvr_multiplier=_f("growth_repeat_cvr_multiplier", DEFAULT_REPEAT_CVR_MULTIPLIER),
        btp_redemption_pct=_f("growth_btp_redemption_pct", DEFAULT_BTP_REDEMPTION_PCT),
    )
