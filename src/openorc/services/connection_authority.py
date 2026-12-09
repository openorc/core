"""Configuration-authority boundary for Workspace Connection administration.

The server-internal authority path for issue #483: every Connection
configuration service distinguishes the ordinary authenticated-Owner caller
from trusted server-internal deployment provisioning through an explicit
``authority`` parameter carrying one of the two module-level singletons.

The boundary is explicit, not inferred:

- HTTP payloads cannot select an authority: no wire DTO, request body, or
  query parameter carries one — the values are process objects, and the
  public transport always delegates with the default Owner authority.
- Owner identity alone cannot select an authority: an authenticated Profile
  UUID is the #52 authentication fact composed by every Owner path; it never
  grants trusted authority. Only code that deliberately imports and passes
  :data:`TRUSTED_CONFIGURATION_AUTHORITY` — the trusted provisioning
  composition (:mod:`openorc.services.connection_provisioning`) and the
  deployment-composed cleanup waiver — exercises it.
- Trusted authority is narrow: it waives ONLY the protected-Connection
  write-protection guards (and the two deployment restrictions) for the
  specific configuration operations — plus exactly one further guard, the
  credential configure service's disabled-Connection conflict, and only
  for the conjunction of trusted authority and a protected
  (``owner_editable=False``) Connection, so trusted provisioning can
  install the initial credential while the Connection is still disabled
  and enable it afterwards through the shared replacement service. Every
  validation, locking/transaction, Vault-atomicity, restrictive
  historical-reference, and applicable audit semantic of the shared
  services applies unchanged; there is no blanket superuser bypass and no
  second configuration engine.

The marker carries no identity and no capability beyond its one boolean
fact, and its ordinary representation names the singleton instead of
echoing construction details.
"""

from __future__ import annotations

from typing import Final

__all__ = [
    "OWNER_CONFIGURATION_AUTHORITY",
    "TRUSTED_CONFIGURATION_AUTHORITY",
    "ConfigurationAuthority",
]


class ConfigurationAuthority:
    """The opaque authority marker carried by configuration services.

    Instances exist only as the two module-level singletons
    (:data:`OWNER_CONFIGURATION_AUTHORITY` and
    :data:`TRUSTED_CONFIGURATION_AUTHORITY`): the constructor is part of
    this module's internal shape, not a public extension point, and callers
    select an authority by importing the intended singleton — never by
    synthesizing one from request material.
    """

    __slots__ = ("_trusted",)

    def __init__(self, *, trusted: bool) -> None:
        self._trusted = trusted

    @property
    def is_trusted(self) -> bool:
        """Whether this authority may operate on protected Connections."""
        return self._trusted

    def __repr__(self) -> str:
        return (
            "TRUSTED_CONFIGURATION_AUTHORITY" if self._trusted else "OWNER_CONFIGURATION_AUTHORITY"
        )

    def __str__(self) -> str:
        return repr(self)


OWNER_CONFIGURATION_AUTHORITY: Final[ConfigurationAuthority] = ConfigurationAuthority(trusted=False)
TRUSTED_CONFIGURATION_AUTHORITY: Final[ConfigurationAuthority] = ConfigurationAuthority(
    trusted=True
)
