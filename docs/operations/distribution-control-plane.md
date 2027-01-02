# Replication and sharding control plane

Open **Operations → Replication** to inspect the current server’s replication
role and reported peers. Open **Operations → Sharding** to inspect where a
composite database routes graph queries. Replication keeps copies of data.
Composite sharding directs different queries to different databases.

## Deployment choices

| Deployment | Operator intent | Control plane behavior |
| --- | --- | --- |
| Standalone | Run one server and keep recovery simple. | Shows the local server and explains how to configure replication at startup. |
| Two-node HA, async | Keep accepting writes when the standby is unavailable. | Shows primary-only acknowledgement and tells operators that the standby can miss recent writes. |
| Two-node HA, quorum | Require a durable standby copy before a write returns success. | Shows the standby sync requirement and the write availability cost of losing that standby. |
| Three data-bearing Raft voters | Elect a leader automatically after losing one voter. | Shows the reported leader, configured majority, local service state, and contacts. Election and write acknowledgement depend on the Raft majority. A connected peer alone does not establish that a majority can commit. |
| Multi-region | Elect leaders within regions and send data between regions. | Shows the local region separately from reported remote regions. A remote contact status does not establish that the remote copy has caught up. |
| Composite sharding | Find the local or remote destination that serves a named route. | Shows authorized constituents from the existing database catalog. Routing uses explicit `USE` clauses. |

[etcd quorum guidance](https://etcd.io/docs/v3.7/faq/) ·
[Cluster configuration](../user-guides/clustering.md) ·
[Composite routing patterns](../user-guides/infinigraph-topology.md)

## Operator workflow

1. Open the standby’s **Replication** page and refresh. Compare the reported
   peer endpoint with the expected primary and identify the exact infrastructure
   resource.
2. Confirm that the primary is powered off in the independent infrastructure
   console. Keep it powered off during recovery. Record the resource ID and
   infrastructure shutdown event or incident reference. The server writes the
   operator, target, reference, and server timestamp to its audit log.
3. Review the **Promotion blocked** reason. The audit entry records an operator
   observation. A separate verified data-and-schema cut is required before the
   standby can acquire write authority. The current graph HA snapshot contains
   node and relationship data, so promotion stays blocked.
4. Use the configured three-voter Raft deployment when unattended recovery is
   required. No operator promotion step is needed for a local Raft election.

[Red Hat fencing guidance](https://api.access.redhat.com/articles/2881341)

## Screen layout and Nielsen Norman mapping

The short numbers identify Jakob Nielsen’s ten
[usability heuristics](https://www.nngroup.com/articles/ten-usability-heuristics/).
The mappings describe the operator task each element supports. They are design
criteria for reviewing the screens and conducting operator walkthroughs.

| Component and placement | Operator intent | Heuristics and design pattern |
| --- | --- | --- |
| Operations navigation with Replication and Sharding adjacent to Health | Find the correct tool during an incident. | **2 Match the real world**, **4 Consistency**, **6 Recognition**. Use familiar names and the existing navigation structure and current-page indicator. |
| Shared page header with a refresh action | Confirm the scope and get a fresh sample on demand. | **1 Visibility**, **3 Control**, **4 Consistency**. Reuse the application header and name the thing being refreshed. |
| Replication status at the top, with server timestamp, mode, node and role | Tell which server answered, what it does and how recent the report is. | **1 Visibility**, **6 Recognition**, **8 Minimalism**. Identity and role are visible without opening a panel. Keep metric charts in Health. |
| Peer and region list beneath status | Identify the endpoint or region that stopped responding. | **1 Visibility**, **2 Match the real world**, **5 Error prevention**. Use text to report contact. Preserve the distinction between contact, durable acknowledgement and authority. |
| Write acknowledgement card | Predict what will happen to writes when a standby goes offline. | **2 Match the real world**, **6 Recognition**, **10 Help**. Pair the startup setting with its consequence in the same place. |
| Leader-election guidance | Choose the automatic failover topology and understand the region boundary. | **2 Match the real world**, **5 Error prevention**, **10 Help**. Explain the majority requirement beside the observed deployment mode. |
| Promotion gate and audit form, below diagnostics | Record external evidence without changing the writer. | **3 Control**, **5 Error prevention**, **6 Recognition**. Identify the exact peer, require a positive confirmation, make Cancel visible, and name the submit action for its audit effect. |
| Inline form failures and audit receipt | Recover from a stale target or unavailable audit log. | **1 Visibility**, **9 Error recovery**. Give a concrete remedy, preserve input on failure, and report the recorded timestamp on success. |
| Composite selector directly above destinations, with the selection in the URL | Inspect one topology at a time and share a specific view. | **3 Control**, **6 Recognition**, **7 Efficiency**, **8 Minimalism**. Use an ordinary select, retain context in the link, and load details for one composite. |
| Constituent cards with placement, target, access, and route | Find the exact database behind an alias and recognize a read-only route before writing. | **2 Match the real world**, **4 Consistency**, **5 Error prevention**, **6 Recognition**. The alias and qualified Cypher route stay visible alongside their destination and access mode. |
| Per-constituent data probes with unavailable and zero shown distinctly | Tell an empty shard from an unobserved one. | **1 Visibility**, **5 Error prevention**, **9 Error recovery**. Keep the observation and the count separate, and offer a topology refresh. |
| Catalog empty state, error states and context links | Navigate to database details or Health without memorizing a path. | **7 Efficiency**, **8 Minimalism**, **9 Error recovery**, **10 Help**. Link to the existing task surface and keep the recovery instructions alongside the issue. |
| One column on a narrow screen, two constituent columns on larger screens | Diagnose from a phone while retaining the same reading order. | **4 Consistency**, **6 Recognition**, **8 Minimalism**. Use semantic headings and labeled fields. Keep outcomes textual and avoid horizontal page scrolling. |

Action confirmation follows NN/g’s guidance to name the affected object and
the actual consequence. Promotion, when eligible, needs a separate deliberate
review showing the source, candidate, cut, effect on writes, and rejoin steps.
Routine refresh and selection need no confirmation.
[Confirmation dialogs](https://www.nngroup.com/articles/confirmation-dialog/)

## API and promotion contract

```mermaid
flowchart TB
    Operations["Operations navigation"]
    Replication["Replication"]
    Sharding["Sharding"]
    Observe["Read local status"]
    Record["Record independent power-off observation"]
    Audit["Server audit log"]
    Catalog["Read authorized composite catalog"]
    Target["Show constituent route, target and data probe"]
    Gate["Future promotion gate: fence, verified cut, durable role"]
    Operations --> Replication --> Observe
    Replication --> Record --> Audit
    Operations --> Sharding --> Catalog --> Target
    Audit -. "Operator evidence" .-> Gate
```

| Endpoint | Contract |
| --- | --- |
| `GET /admin/replication` | Admin-only, fresh local status. Returns reported mode, role, peers and sample time. Fence observation is available only for an authenticated operator on a ready standby with a file-backed audit log. |
| `POST /admin/replication/fence-observations` | Admin-only JSON. Requires the configured peer endpoint, infrastructure resource, external reference and explicit confirmation of power-off. Writes an audit observation and returns the recorded timestamp. A changed role or mismatched peer is a conflict. |
| `SHOW DATABASES` and `GET /db/{name}` | Existing access-checked catalog and composite details. Supplies routing, access and count provenance to Sharding. |

The remaining native two-node promotion work requires a durable common
checkpoint spanning graph data, schema and the replication cursor. A peer fence
request over authenticated transport now records the local fence in the graph
directory before returning success. Startup refuses that directory even when
cluster settings change. The local record does not establish independent power
fencing. Reusing a fenced directory requires the verified rejoin workflow. The
checkpoint must identify the pair and include all acknowledged records
required by its policy. For async operation, any primary-only tail that cannot
be recovered needs a separate explicit recovery decision. Before granting
writes, persist the new role under the verified checkpoint. Rejoin must keep
the previous primary out of the write path until it has been reconciled and
has caught up. A process restart must preserve those authority and checkpoint
decisions.

Acceptance cases for promotion include a standby missing pre-existing schema
despite matching WAL positions, a lost peer reply, a primary reboot during
recovery, an interrupted snapshot install, both acknowledgement policies, and
former-primary rejoin under live writes. The operator observation workflow
does not exercise a role change. Shard movement, balancing and automatic
partition routing require storage capabilities beyond the composite catalog.
