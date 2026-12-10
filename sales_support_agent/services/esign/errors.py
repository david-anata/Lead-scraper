"""Errors a staff member or signer can act on."""


class EsignError(Exception):
    """A predictable failure with one sentence of operator-facing copy."""

    def __init__(self, message: str) -> None:
        self.message = message
        super().__init__(message)
