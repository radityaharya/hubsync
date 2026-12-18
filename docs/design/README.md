# Design notes

Proposed designs that change or extend the v1 architecture. These are not
normative; the engineering spec (`docs/spec.md`) and the code remain the
contract. Each note states problem, goals/non-goals, design, wire/schema
impact, rollout, failure modes, test plan, open questions and alternatives,
with citations to the current code.

| Design | Status | What it covers |
| --- | --- | --- |
| [Hub-assigned versions and conflicts](hub-assigned-versions.md) | proposed | Replace wall-clock LWW on shared tables with hub-assigned monotonic row versions, base-version checks on every table, explicit conflict strategies, and fast-path/sequential validity. |
| [Continuous anti-entropy](continuous-anti-entropy.md) | proposed | Continuous per-table, owner-key-range checksum verification built on `internal/verify`, bounded load, and automatic repair through backfill/reload. |
| [Logical-decoding capture backend](logical-decoding-backend.md) | proposed, optional | A second capture backend using logical decoding: ordering vs the commit ticket, slot failover/limits, WAL retention/invalidation, coverage gaps and throughput ceiling. |
| [Ingest/apply split](ingest-apply-split.md) | proposed; first version in progress | Spool-then-apply push ingest with separated worker/connection pools and stream deadlines so slow clients cannot pin apply capacity; notes what the first (synchronous, request-scoped spool) version leaves open. |
| [Scale-out](scale-out.md) | proposed analysis | Limits of one hub, what the 500-spoke benchmark must measure, sharding by node group/site range vs cascading hubs. |

Open risks that these designs address are tracked in `docs/spec.md` §15 and
the key-decisions table.
