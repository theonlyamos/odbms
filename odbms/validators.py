from .fields import EmailField


def validate_email(email: str) -> bool:
    """Return True for a valid email address, else raise TypeError (kept for backwards compatibility)."""
    try:
        EmailField.validate_email(email)
    except ValueError as exc:
        raise TypeError('Provide a valid email address') from exc
    return True
