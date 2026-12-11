"""Wire format shared by the wind-farm edge gateway and the simulated center.

Batches travel as JSON documents.  A batch is identified by ``(machine_id,
seq)`` where ``seq`` starts at 1 and increases by one for every batch a
machine produces.  Re-sending the same batch is always allowed and must not
create a second ledger entry.

A key invariant of this system: a batch from machine ``m`` may only be
appended once the center has acknowledged ``m``'s batch ``seq - 1``.  The
gateway keeps at most one batch per machine "in flight" to the center, which
is what makes ordering, exactly-once and the center's "next expected seq"
contract line up even across gateway crashes.
"""

from __future__ import annotations

import re

MACHINE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")


class ProtocolError(ValueError):
    """Raised when an inbound request is not a well-formed batch."""


def validate_machine_id(machine_id: object) -> str:
    if not isinstance(machine_id, str) or not MACHINE_ID_RE.match(machine_id):
        raise ProtocolError(
            "machine_id must be 1-64 chars of [A-Za-z0-9._:-] and start alphanumeric"
        )
    return machine_id


def validate_seq(seq: object) -> int:
    # bool is an int subclass; reject it explicitly.
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
        raise ProtocolError("seq must be a positive integer")
    return seq


def validate_samples(samples: object) -> list:
    if not isinstance(samples, list):
        raise ProtocolError("samples must be a list")
    if len(samples) > 10_000:
        raise ProtocolError("too many samples in one batch (max 10000)")
    return samples


def parse_batch(payload: object) -> tuple[str, int, list]:
    """Parse and validate an ingestion request body.

    Returns ``(machine_id, seq, samples)``.  Anything that is not a valid
    batch raises :class:`ProtocolError`; the caller maps that to HTTP 400.
    """
    if not isinstance(payload, dict):
        raise ProtocolError("request body must be a JSON object")
    machine_id = validate_machine_id(payload.get("machine_id"))
    seq = validate_seq(payload.get("seq"))
    samples = validate_samples(payload.get("samples", []))
    return machine_id, seq, samples


def center_reply(machine_id: str, expected_seq: int, **extra: object) -> dict:
    """Reply body for every center response.

    ``expected_seq`` is always the next seq the center wants from this
    machine, whether the batch was newly accepted, a duplicate, or rejected.
    """
    body: dict = {"machine_id": machine_id, "expected_seq": expected_seq}
    body.update(extra)
    return body
