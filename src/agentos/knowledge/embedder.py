"""Text embeddings behind one interface, so the provider can be swapped.

``OpenAICompatibleEmbedder`` calls any OpenAI-compatible embeddings endpoint
(Qwen's, a local Ollama, and so on) and imports the SDK only when it builds a real client, so importing this module
never needs a key or the network. ``FakeEmbedder`` is deterministic and local,
for tests. Keys are passed in by the caller and are never read, logged or
printed here.
"""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Protocol

from agentos.usage import UsageRecorder
from agentos.workflows import INDEX_TIMEOUT

# One embeddings request gives up long before the indexing activity's timeout (which covers
# a page's batches one after another), and the SDK never retries: Temporal owns retries.
EMBED_REQUEST_TIMEOUT_SECONDS = INDEX_TIMEOUT.total_seconds() / 5
SDK_MAX_RETRIES = 0

# The endpoint accepts at most this many inputs per request.
BATCH_SIZE = 10


class Embeddings(list):
    """The vectors of one ``embed`` call, plus the billed input count the endpoint reported.

    ``billed`` is None when the endpoint does not report usage. It is a list in
    every other way, so callers that only want the vectors need not know.
    """

    billed: int | None = None


@dataclass(frozen=True)
class Paid:
    """The batches the endpoint answered before an ``embed`` call failed. ``billed`` is as in
    ``Embeddings``."""

    billed: int | None


_PAID = "agentos_paid"  # the attribute of the error that carries it


def paid_before(err: BaseException) -> Paid | None:
    """What a failed ``embed`` call was billed for all the same; None when nothing."""
    return getattr(err, _PAID, None)


class Embedder(Protocol):
    model: str
    dimensions: int

    async def embed(self, texts: list[str]) -> list[list[float]]:
        """Return one vector of ``dimensions`` floats per text, in order. An error after some
        batches were answered says what they cost (``paid_before``)."""
        ...


class OpenAICompatibleEmbedder:
    """Embeds through an OpenAI-compatible endpoint, at most 10 texts per call.

    ``client`` lets tests pass a fake; when it is ``None`` the real
    ``openai.AsyncOpenAI`` client is built for ``base_url``.
    """

    def __init__(
        self,
        api_key: str,
        base_url: str,
        model: str,
        dimensions: int,
        client=None,
        http_client=None,
    ):
        if client is None:
            from openai import AsyncOpenAI

            client = AsyncOpenAI(
                api_key=api_key,
                base_url=base_url,
                timeout=EMBED_REQUEST_TIMEOUT_SECONDS,
                max_retries=SDK_MAX_RETRIES,
                http_client=http_client,
            )
        self._client = client
        self.model = model
        self.dimensions = dimensions

    async def embed(self, texts: list[str]) -> list[list[float]]:
        vectors = Embeddings()
        vectors.billed = 0
        answered = False
        try:
            for start in range(0, len(texts), BATCH_SIZE):
                batch = texts[start : start + BATCH_SIZE]
                resp = await self._client.embeddings.create(
                    model=self.model,
                    input=batch,
                    dimensions=self.dimensions,
                    encoding_format="float",
                )
                answered = True
                self._add(vectors, resp, len(batch))
        except BaseException as err:  # a cancelled call was billed too
            if answered:
                setattr(err, _PAID, Paid(vectors.billed))
            raise
        return vectors

    def _add(self, vectors: Embeddings, resp, expected: int) -> None:
        """One batch's billed count and vectors."""
        reported = getattr(getattr(resp, "usage", None), "prompt_tokens", None)
        known = isinstance(reported, int) and not isinstance(reported, bool)
        vectors.billed = vectors.billed + reported if known and vectors.billed is not None else None
        data = sorted(resp.data, key=lambda d: d.index)
        if len(data) != expected:
            raise ValueError(f"expected {expected} embeddings, got {len(data)}")
        for item in data:
            vector = list(item.embedding)
            if len(vector) != self.dimensions:
                raise ValueError(f"expected {self.dimensions} dimensions, got {len(vector)}")
            vectors.append(vector)


async def embed_billed(
    embedder: Embedder, record: Callable[[int | None], Awaitable[object]], texts: list[str]
) -> list[list[float]]:
    """The texts' vectors. ``record`` is told what was billed: for all of them, or, when the
    call fails, for those answered before it did."""
    try:
        vectors = await embedder.embed(texts)
    except BaseException as err:
        paid = paid_before(err)
        if paid is not None:
            await record(paid.billed)
        raise
    await record(getattr(vectors, "billed", None))
    return vectors


async def embed_page(
    embedder: Embedder, usage: UsageRecorder | None, tenant_id: str, key: str, chunks: list[str]
) -> list[list[float]]:
    """The chunks' vectors, with one usage row under ``key`` for what they cost."""
    if not chunks:
        return []

    async def record(billed: int | None) -> None:
        if usage is not None:
            await usage.embedding(tenant_id=tenant_id, key=key, model=embedder.model, billed=billed)

    return await embed_billed(embedder, record, chunks)


class FakeEmbedder:
    """Deterministic test embedder: lowercase words hashed into buckets, L2-normalized.

    Texts that share words end up close together. ``texts_embedded`` counts how many
    texts were embedded, so tests can see whether anything was re-embedded.
    ``usage_per_text`` is the billed count it reports per text; None reports no usage.
    ``fail_embed_for`` makes the endpoint refuse one exact text (a lasting refusal), the
    injection point for the one-bad-file path; it lives here, not monkeypatched per test.
    """

    def __init__(self, dimensions: int = 1024, model: str = "fake-embed"):
        self.model = model
        self.dimensions = dimensions
        self.texts_embedded = 0
        self.usage_per_text: int | None = 1
        self.embed_errors: dict[str, Exception] = {}

    def fail_embed_for(self, text: str, error: Exception) -> None:
        """Make every embed of a batch containing ``text`` raise ``error``."""
        self.embed_errors[text] = error

    async def embed(self, texts: list[str]) -> list[list[float]]:
        for text in texts:
            if text in self.embed_errors:
                raise self.embed_errors[text]
        self.texts_embedded += len(texts)
        vectors = Embeddings(self._one(t) for t in texts)
        if self.usage_per_text is not None:
            vectors.billed = self.usage_per_text * len(texts)
        return vectors

    def _one(self, text: str) -> list[float]:
        vector = [0.0] * self.dimensions
        for word in re.findall(r"[a-z0-9]+", text.lower()):
            bucket = int.from_bytes(hashlib.sha256(word.encode()).digest()[:8], "big")
            vector[bucket % self.dimensions] += 1.0
        norm = math.sqrt(sum(v * v for v in vector))
        if norm == 0:
            return vector
        return [v / norm for v in vector]
