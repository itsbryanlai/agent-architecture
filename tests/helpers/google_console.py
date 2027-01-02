"""A console with both Google connections, an encrypted credential store and a fake Google."""

from __future__ import annotations

import secrets as token_source

from agentos.connectors.google_iam import FakeGoogleAccounts
from agentos.credentials import GOOGLE_USER, InMemoryCredentialStore, TenantCredentials
from agentos.drive_connections import InMemoryDriveConnectionStore
from agentos.google_connections import InMemoryCalendarConnectionStore
from agentos.google_signin import GoogleSignIn, GoogleSignInConfig, HttpGoogleOAuth
from agentos.payload_codec import decrypt_for_tenant
from tests.conftest import TENANT
from tests.helpers.console_harness import ConsoleHarness
from tests.helpers.google_oauth import CLIENT_ID, NOW, google_transport
from tests.helpers.keys import RefreshableKeyStore


async def build(seen: dict | None = None, *, signin: bool = True, **claims):
    """A console with Drive and Calendar, an encrypted credential store and, unless ``signin``
    is False, the sign-in as the agent's Google account over a mocked token endpoint."""
    keys = RefreshableKeyStore({(TENANT, 1): token_source.token_bytes(32)})
    await keys.refresh()
    credential_store = InMemoryCredentialStore()
    credentials = TenantCredentials(credential_store, keys)
    drive, calendar = InMemoryDriveConnectionStore(), InMemoryCalendarConnectionStore()
    google = FakeGoogleAccounts()
    config = GoogleSignInConfig(CLIENT_ID, "google-secret")
    oauth = HttpGoogleOAuth(
        config, google_transport({} if seen is None else seen, **claims), clock=lambda: NOW
    )
    h = ConsoleHarness(
        drive=drive,
        calendar=calendar,
        google=google,
        credentials=credentials,
        google_signin=GoogleSignIn(config, oauth) if signin else None,
    )
    await h.seed_members()
    h.keys, h.credentials, h.credential_store = keys, credentials, credential_store
    h.drive, h.calendar, h.google = drive, calendar, google
    return h


async def stored_token(h) -> str | None:
    row = await h.credential_store.get(TENANT, GOOGLE_USER)
    if row is None:
        return None
    return decrypt_for_tenant(h.keys, TENANT, row.ciphertext, row.key_version).decode()
