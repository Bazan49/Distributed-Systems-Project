from source.domain.envelope import Envelope
from source.domain.identifiers import MessageId, UserId
from source.domain.records import PutOutcome


class InMemoryMailboxStore:
    """Dict-based MailboxStorePort for tests. Keeps insertion order (oldest first)."""

    def __init__(self) -> None:
        self._queues: dict[UserId, dict[MessageId, tuple[Envelope, int]]] = {}
        self._nonces: dict[str, int] = {}  # nonce -> forget after (ms)

    def put(self, envelope: Envelope, expires_at_ms: int) -> PutOutcome:
        queue = self._queues.setdefault(envelope.receiver, {})
        if envelope.message_id in queue:
            return PutOutcome.ALREADY_PRESENT
        queue[envelope.message_id] = (envelope, expires_at_ms)
        return PutOutcome.STORED

    def fetch(self, receiver: UserId, limit: int, now_ms: int) -> list[Envelope]:
        queue = self._queues.get(receiver, {})
        alive = [env for env, expires_at_ms in queue.values() if expires_at_ms > now_ms]
        return alive[:limit]

    def delete(self, receiver: UserId, message_ids: list[MessageId]) -> int:
        queue = self._queues.get(receiver, {})
        removed = 0
        for message_id in message_ids:
            if queue.pop(message_id, None) is not None:
                removed += 1
        return removed

    def purge_expired(self, now_ms: int) -> int:
        removed = 0
        for queue in self._queues.values():
            for message_id in [m for m, (_, exp) in queue.items() if exp <= now_ms]:
                del queue[message_id]
                removed += 1
        return removed

    def remember_nonce(self, nonce: str, forget_after_ms: int) -> bool:
        if nonce in self._nonces:
            return False
        self._nonces[nonce] = forget_after_ms
        return True

    def forget_nonces(self, now_ms: int) -> int:
        old = [n for n, until in self._nonces.items() if until < now_ms]
        for nonce in old:
            del self._nonces[nonce]
        return len(old)
