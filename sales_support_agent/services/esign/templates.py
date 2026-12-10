"""Built-in agreement starters.

Every commercial clause is marked PLACEHOLDER. These are structures for
staff to replace with approved terms. They are not Anata's final contracts
and they are not legal advice.
"""

from __future__ import annotations


OFFERINGS: dict[str, str] = {
    "arena_event": "Arena event booking",
    "equipment_rental": "Equipment rental",
    "tenant_parking": "Tenant or parking license",
    "boulder_ranch": "Boulder Ranch",
    "outside": "Outside contract",
}

CONSENT_VERSION = "esign-consent-2026-12"

CONSENT_TEXT = """Electronic signature consent

By checking the box and typing your name, you agree to the following for this agreement only:

1. You can read this agreement in your browser, and you can save or print the PDF.
2. You consent to receive and sign this agreement electronically instead of on paper, under the federal ESIGN Act and the Uniform Electronic Transactions Act as adopted in Utah.
3. Your typed name is your signature, and you intend it to sign this agreement.
4. Anata will keep the time, the SHA-256 fingerprint of the PDF you reviewed, your email address, your IP address, and your browser.
5. Before you sign, you may ask for a paper copy or refuse electronic signing by closing this page and emailing building@anatainc.com. After you sign, email that address to request a copy of the signed PDF.
6. Words marked PLACEHOLDER are not final terms. Do not sign a document that still says PLACEHOLDER unless the sender told you this copy is a sample.

This page records your consent. It does not notarize the agreement or check a government ID."""


_ARENA = """PLACEHOLDER TERMS — NOT AN APPROVED ANATA CONTRACT

This is a sample structure for an Arena event booking. Every item marked PLACEHOLDER must be replaced with approved terms before a customer signs. This text is not legal advice and it is not Anata's final event agreement.

Parties
Customer: [CUSTOMER NAME] ([CUSTOMER EMAIL])
Anata signer: [ANATA SIGNER NAME] ([ANATA SIGNER EMAIL])

Event
Space: [PLACEHOLDER: space name, for example The Arena]
Event name: [PLACEHOLDER: event name]
Date and time: [PLACEHOLDER: date, start, and end, including setup and teardown]
Expected attendance: [PLACEHOLDER: attendance]

Commercial terms
Fee: [PLACEHOLDER: fee, what it includes, and when it is due]
[PLACEHOLDER: deposit, cancellation, overtime, insurance, house rules, and anything else the approved Arena agreement says. Paste those terms here and delete this line.]

Signing
The customer signs first. Anata countersigns after that. The signature record is an audit page added to the PDF after both parties sign. That page is not part of the document fingerprint.
"""

_RENTAL = """PLACEHOLDER TERMS — NOT AN APPROVED ANATA CONTRACT

This is a sample structure for an equipment rental, including chairs. Replace every PLACEHOLDER before sending. This text is not legal advice and it is not Anata's final rental agreement.

Parties
Renter: [CUSTOMER NAME] ([CUSTOMER EMAIL])
Anata signer: [ANATA SIGNER NAME] ([ANATA SIGNER EMAIL])

Equipment
What is rented: [PLACEHOLDER: items, for example chairs]
Quantity: [PLACEHOLDER: quantity]
Rental window: [PLACEHOLDER: pickup and return dates]
Fee: [PLACEHOLDER: fee]
Handoff: [PLACEHOLDER: pickup, delivery, or on-site use]

[PLACEHOLDER: condition, damage, loss, late return, and any other approved rental terms. Paste those terms here and delete this line.]
"""

_LICENSE = """PLACEHOLDER TERMS — NOT AN APPROVED ANATA CONTRACT

This is a sample structure for a tenant license or a parking license. It is not a lease, it is not legal advice, and it is not Anata's approved license. Replace every PLACEHOLDER before sending. Boulder Ranch does not have a built-in template; upload that lease instead.

Parties
Licensee: [CUSTOMER NAME] ([CUSTOMER EMAIL])
Company: [PLACEHOLDER: company name]
Anata signer: [ANATA SIGNER NAME] ([ANATA SIGNER EMAIL])

License
Suite, stall, or area: [PLACEHOLDER: suite or parking stall]
Term: [PLACEHOLDER: start date, end date, and renewal]
Fee: [PLACEHOLDER: fee and when it is due]

[PLACEHOLDER: permitted use, parking rules, termination, and insurance. Paste the approved license terms here and delete this line.]
"""


TEMPLATES: dict[str, dict[str, str]] = {
    "arena_event": {
        "offering": "arena_event",
        "label": "Arena event",
        "summary": "A starter for an Arena booking. The commercial terms are placeholders.",
        "title": "Arena event booking agreement",
        "body": _ARENA,
    },
    "equipment_rental": {
        "offering": "equipment_rental",
        "label": "Equipment rental",
        "summary": "A starter for chairs and other building equipment. The rental terms are placeholders.",
        "title": "Equipment rental agreement",
        "body": _RENTAL,
    },
    "tenant_parking": {
        "offering": "tenant_parking",
        "label": "Tenant or parking license",
        "summary": "A starter for a suite or parking license. It is not a lease.",
        "title": "Tenant and parking license agreement",
        "body": _LICENSE,
    },
}


def template_or_default(template_key: str) -> dict[str, str]:
    """Return a known starter. Unknown keys fall back to the Arena starter."""

    return TEMPLATES.get(template_key) or TEMPLATES["arena_event"]


def fill_party_tokens(
    body: str,
    *,
    signer_name: str,
    signer_email: str,
    countersigner_name: str,
    countersigner_email: str,
) -> str:
    """Replace party tokens only. PLACEHOLDER commercial terms stay visible."""

    return (
        body.replace("[CUSTOMER NAME]", signer_name.strip() or "[CUSTOMER NAME]")
        .replace("[CUSTOMER EMAIL]", signer_email.strip() or "[CUSTOMER EMAIL]")
        .replace("[ANATA SIGNER NAME]", countersigner_name.strip() or "[ANATA SIGNER NAME]")
        .replace("[ANATA SIGNER EMAIL]", countersigner_email.strip() or "[ANATA SIGNER EMAIL]")
    )


def amendment_starter(*, number: int, parent_title: str, parent_id: str, parent_hash: str) -> str:
    """A blank amendment that points at the signed parent and invents no new terms."""

    return f"""PLACEHOLDER AMENDMENT — replace this with the approved change before sending.

Amendment {number} to "{parent_title}"
Parent agreement id: {parent_id}
Parent document fingerprint (SHA-256): {parent_hash}

This amendment changes only what is written below. Every other term in the signed agreement stays as signed.

[PLACEHOLDER: describe the change in approved language and delete this line.]
"""
