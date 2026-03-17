"""CAN-SPAM compliance validators for USA leads."""

import re
from typing import Any


def validate_email(
    subject: str,
    body: str,
    physical_address: str,
) -> dict[str, Any]:
    """Validate an email against CAN-SPAM requirements."""
    errors = []

    if not physical_address or len(physical_address.strip()) < 10:
        errors.append("physical_address")

    if not subject or not subject.strip():
        errors.append("subject_empty")

    if check_subject_deceptive(subject, body):
        errors.append("subject_deceptive")

    return {"valid": len(errors) == 0, "errors": errors}


def opt_out_footer(unsubscribe_url: str) -> str:
    """Return CAN-SPAM compliant opt-out footer for USA emails."""
    return (
        "---\n"
        f"To unsubscribe from future emails, visit: {unsubscribe_url}\n"
        "You can also reply to this email with 'unsubscribe'.\n"
        "We will honor your request within 10 business days."
    )


def check_subject_deceptive(subject: str, body: str) -> bool:
    """Check if subject line is deceptive. Returns True if deceptive."""
    subject_stripped = subject.strip()
    if re.match(r"^(Re|Fwd|FW|RE):\s", subject_stripped):
        return True
    return False
