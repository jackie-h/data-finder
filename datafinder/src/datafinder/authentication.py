"""How a connection to a database proves who is connecting. It is given with the connection (``MappingRuntime(..., authentication=...)``, or to an engine),
and each engine does what it needs to for the kind: an engine that cannot use a kind refuses it."""
from __future__ import annotations

from dataclasses import dataclass


class Authentication:
    """The base of the kinds of authentication."""


@dataclass(frozen=True)
class BasicAuthentication(Authentication):
    """A user and password. What a URL has (``oracle://user:password@host/service``) is the same, and this takes its place when both are given."""
    user: str
    password: str = ""

    def __repr__(self) -> str:
        return f"BasicAuthentication(user={self.user!r}, password='***')"


@dataclass(frozen=True)
class KerberosAuthentication(Authentication):
    """The Kerberos ticket of the process (from ``kinit``), with no user or password."""


@dataclass(frozen=True)
class AwsIamAuthentication(Authentication):
    """AWS IAM database authentication (RDS and Aurora): there is no password, and each new connection asks AWS for a token that lasts 15 minutes, which it
    sends in its place. The user is the URL's, and the AWS credentials are the usual ones (an instance or task role, SSO, environment variables). ``region``
    is that of the database, and the one of the AWS configuration when there is none."""
    region: str | None = None


def authentication_of(authentication: Authentication | str | None) -> Authentication | None:
    """The authentication, where it may be given as a name: ``"kerberos"`` or ``"aws_iam"`` or ``"basic"`` (a user and password in the URL)."""
    if authentication is None or isinstance(authentication, Authentication):
        return authentication
    kinds = {"kerberos": KerberosAuthentication, "aws_iam": AwsIamAuthentication}
    if authentication.lower() == "basic":
        return None
    if authentication.lower() not in kinds:
        raise ValueError(f"The authentication '{authentication}' is not known: use 'kerberos', 'aws_iam', 'basic', or an Authentication")
    return kinds[authentication.lower()]()
