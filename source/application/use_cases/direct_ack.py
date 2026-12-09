"""Checking a direct delivery's acknowledgement, on the sender's side.

The direct transport sends an envelope to the endpoint in the receiver's
presence and gets a ``DirectAck`` back. Only a genuine one, signed by the
receiver for that very message, lets the sender mark the message delivered;
anything else means "not delivered" and the mailboxes are used.

The domain gives the bytes and the identity rule, the crypto port checks
the signature.
"""

from __future__ import annotations

from source.application.ports.crypto import CryptoPort
from source.domain.direct_ack import DirectAck
from source.domain.identifiers import MessageId, UserId


def check_direct_ack(
    ack: DirectAck, *, message_id: MessageId, receiver: UserId, crypto: CryptoPort
) -> bool:
    """Is ``ack`` a genuine acknowledgement of ``message_id`` by ``receiver``?

    The sender calls it with the message it sent and the user it sent it to.
    False for an acknowledgement of another message, by another user, with a
    key that is not the receiver's, or with a bad signature.
    """
    return (
        ack.message_id == message_id
        and ack.receiver == receiver
        and ack.identity_matches()
        and crypto.verify(ack.public_key, ack.signing_bytes(), ack.signature)
    )
