# Fine-grained access control

FGAC is opt-in. With it disabled, NornicDB uses the existing role entitlements,
per-database allowlist, and database privileges. With it enabled, authenticated
users keep their role memberships and the runtime evaluates the privileges and
fine-grained entitlements assigned to those roles. A matching deny takes
precedence over grants across roles.

## Enable FGAC

In the server configuration, set:

```yaml
auth:
  fgac_enabled: true
```

The equivalent environment setting is `NORNICDB_FGAC_ENABLED=true`. Restart the
server to change modes. FGAC requires authentication and a writable system role
store. On first activation with an empty catalog, NornicDB grants the built-in
administrator explicit control of the registered operations. The automatic
`PUBLIC` membership grants access to the user's home database and execution
access to procedures and functions. Each procedure still enforces the access
required by its underlying operation. These public privileges can be revoked.

After enabling FGAC on an existing installation, open **Database Access** to
map existing role memberships to fine-grained entitlements. Catalog edits must
preserve policy-management access for the built-in administrator.

With FGAC off, RBAC uses its own records and the FGAC catalog stays dormant on
disk. The FGAC routes and editor are available only while FGAC is on. During
reactivation, a renamed role keeps its policy and a deleted role loses its
assignments, even when a new role uses the same name. Custom assignments
created by the earlier development checkpoint need to be assigned again.

To resume legacy RBAC, restart with FGAC disabled. If a catalog is damaged,
restore a known-good system backup before enabling FGAC again.

## Configure graph privileges over Bolt

Run security administration statements on the `system` database. In this
example, the application database is `nornic`:

```cypher
CREATE ROLE article_reader IF NOT EXISTS;
GRANT ACCESS ON DATABASE nornic TO article_reader;
GRANT TRAVERSE ON GRAPH nornic NODES Article TO article_reader;
GRANT READ {title, summary} ON GRAPH nornic NODES Article TO article_reader;
GRANT ROLE article_reader TO alice;
SHOW ROLE article_reader PRIVILEGES AS COMMANDS;
```

Alice can match `Article` nodes. Cypher sees unreadable properties as absent,
including while evaluating predicates, projection, and aggregation. A
relationship is visible only when its traversal and both endpoints' traversal
are allowed. A write that fails authorization aborts its Cypher transaction.

### Property writes and name confidentiality

NornicDB and Neo4j Enterprise both check property-write privileges separately
from read privileges, and both require `CREATE NEW PROPERTY NAME` for a
previously unregistered property name. Read projections, predicates and
`keys()` use the caller's readable properties.

NornicDB applies an additional check to node and relationship writes under
FGAC. A caller without `CREATE NEW PROPERTY NAME` needs property-read access
for the name on the target to set or remove it. Setting a value also requires
an existing name in that database. A registered but unreadable name and a
new name both receive the same authorization error when setting a value.
Whole-map replacements by these callers preserve unreadable properties that
the map omits. Explicitly including an unreadable name in the replacement
still requires authorization.

Neo4j Enterprise permits a write to a registered name with `SET PROPERTY`
even when the caller cannot read that property. Workloads that depend on
that behavior can either grant narrowly scoped `READ` on the intended fields
or grant database-wide `CREATE NEW PROPERTY NAME` alongside the existing
property-write permissions. Granting token creation alone does not authorize
any property write or read.

`db.propertyKeys()` under NornicDB FGAC lists names found on caller-visible
nodes and relationships after property filtering. Neo4j Enterprise filters
its database token catalog, so it can also list an authorized name with no
value on a visible entity. See the
[Neo4j write privileges reference](https://neo4j.com/docs/operations-manual/current/authentication-authorization/privileges-writes/).

### Writes beside other clients

Statements of a user with fine-grained rights write under the same rules as all others
([Transactions](../user-guides/transactions.md)): commit is refused when something that
they read has changed, and a second writer waits for the first. What the user may not
see is no part of that. A change of a hidden node or relationship refuses nothing, and
neither does one of a property that the user may not read, even when the statement read
the node as a whole (`properties(n)`, `keys(n)`): the commit compares what the user was
given. The error of a conflict at a lock or a unique key names no node. A `MERGE` waits
for another client that makes a node with the same unique key only when the user may
create such a key, because the wait tells that the key is taken.

One limit: when the right to read a property depends on another property of the node, a
statement reads the node as a whole, and another client adds the first property
afterwards, the rights at the time of the commit decide whether that refuses the commit.

### Search and vectors

Keyword and vector searches query the database's existing indexes. Search
returns only graph-visible nodes and relationships, with their readable
properties. When traversal or property reads are restricted, keyword ranking
uses only the documents and fields readable by the caller. A restricted
search reads the shared index population once to derive its visible field
masks and BM25 statistics. Later searches reuse that bounded metadata while
the graph, index, and effective policy revisions stay the same. If revision
tracking or field provenance is unavailable, each restricted search projects
the readable corpus before ranking. Callers with unrestricted traversal and
property reads use the existing shared scoring path without that scan.
Time-based decay and manual suppression also disable reuse because visibility
or a query-local reveal scope can change without a graph write.
The first startup with this index format rebuilds older BM25 checkpoints from
graph storage to record the words of each property.

A vector stored in a graph property requires read access to that property.
Managed vectors require `graph.node.embedding.read` or
`graph.relationship.embedding.read` and permission to read all properties of
the source entity. This also applies to existing vectors, whose stored data
does not identify every source property. Vectors stored as graph properties
continue to use the permission on the vector property.
Matches and result properties are still projected under the caller's read
permissions. Searches reuse stored vectors without calling the document
embedder to rebuild them. Indexed vector candidates are checked through
bounded, authorized node batches when they share owners and through point
reads when owners are mostly distinct. Their admission decisions are reused
for the same graph and effective policy revision when revision tracking is
available and decay and manual suppression are off. Exact vector page
completion and relationship vector ranking can still examine the full indexed
population.

For a property-vector query, a role with an unconditional read grant over the
entire indexed label population scores the shared vectors directly. A narrower
role checks the indexed population through its projected graph before scoring,
so hidden vectors cannot affect scores or query-dependent work. That first
read can grow with index size; subsequent queries reuse admission decisions
while the graph and policy revisions remain stable. An index larger than the
admission cache limit, or a source without stable revision tracking, requires
another check on each query.

Declared full-text procedures reuse the shared document view for a principal
that can read the whole node or relationship corpus. Other principals retain
a projected document view for a stable graph and effective policy revision;
the first query and any revision change rebuild it. Retention is bounded, so
memory pressure or several active policies can cause another rebuild.

Indexed Cypher node lookups use property postings when the principal can read
the indexed property for every node in that label. Conditional, denied, or
entity-specific grants keep the scoped scan. Deterministic read results may
be cached for a stable policy and graph revision; writes, transactions, time
decay, and other non-cacheable statements still execute normally. Bolt
auto-commit reads stream for FGAC principals and recheck policy admission at
each PULL. The first rows no longer require materializing a large result.

To select rows by stored data, use a property rule:

```cypher
GRANT MATCH {title} ON GRAPH nornic
FOR (a:Article) WHERE a.published = true TO public_article_reader;
```

The rule evaluates `published` against the stored entity. The grant exposes
`title` and traversal. Inspect the current account's effective NornicDB rules
at `GET /auth/fgac/effective`. Use `SHOW USER PRIVILEGES` to inspect its
Cypher-managed privileges.

## Define reusable entitlements

With FGAC enabled, open **Security → Database Access**. Select a role or choose
**New role**, then open **Entitlements** to review the role's current access.
Assign an existing definition or choose **Create and assign**.
Choose an action, decide whether it grants or denies access, and set its
database, entity type, entity handle, or property scope as applicable. Review
the draft, then choose **Save changes**. The **Members** view shows current
members and supports adding or removing users. The entitlement library lets
you maintain a definition reused by several roles.

The example below stages a read entitlement for the `summary` property on
`Incident` nodes in the `nornic` database. To run a graph query, the member
also needs database access and traversal for the intended nodes.

![The FGAC editor showing the database, node label, and property scope](../assets/images/fgac/entitlement-editor.png)

See the [saved role](../assets/images/fgac/role-entitlements.png) and
[member assignment on mobile](../assets/images/fgac/role-members-mobile.png).

The editor offers individual actions for managed embedding, Heimdall, and
knowledge policy operations. Feature actions and access to the graph used by
the feature are independent grants. The existing Database Access layout is
shown when FGAC is disabled so administrators can continue editing RBAC.

### HTTP route grants

The RBAC `read` and `write` route table applies when FGAC is disabled. With
FGAC enabled, grant the action below to a role through the catalog; collective
Cypher privileges do not grant these feature actions. A database action also
needs access to its database and any graph or property grants used by the
operation. The route grant for MCP or GraphQL opens that API; a tool or query
inside it can require another action.

| Route | FGAC action |
| --- | --- |
| `GET /db/{database}` | `database.stats.read` |
| `GET /status` | `dbms.service.status.read` |
| `GET /metrics` | `dbms.service.metrics.read` |
| `POST /nornicdb/search`, `POST /nornicdb/similar` | `database.search.execute` |
| `POST /nornicdb/search/rebuild` | `database.search.rebuild` |
| `GET /nornicdb/decay` | `knowledge.decay.info` |
| `GET /nornicdb/embed/stats` | `embedding.status.read` |
| `GET /nornicdb/embed/failures` | `embedding.failures.list` |
| `POST /nornicdb/embed/trigger` | `embedding.trigger` |
| `POST /nornicdb/embed/retry-failures` | `embedding.failures.retry` |
| `POST /nornicdb/embed/pause`, `CALL apoc.embedding.pause()` | `embedding.pause` |
| `POST /nornicdb/embed/resume`, `CALL apoc.embedding.resume()` | `embedding.resume` |
| `GET /nornicdb/embed/status`, `CALL apoc.embedding.status()` | `embedding.status.read` |
| `POST /graphql` | `dbms.api.graphql`; graph operations can need more |
| `POST /mcp` | `dbms.api.mcp`; tools also need `mcp.invoke.<tool>` |
| `POST /gdpr/export` or `POST /gdpr/{database}/export` | Access to the selected database and `dbms.gdpr.self.export` for your own data or `dbms.gdpr.user.export` for any subject |
| `POST /gdpr/delete` or `POST /gdpr/{database}/delete` | Access to the selected database and `dbms.gdpr.self.delete` for your own data or `dbms.gdpr.user.delete` for any subject |
| `GET /auth/entitlements` | `dbms.security.policy.manage` |

`dbms.security.policy.manage` also permits policy changes, so do not grant it
solely to read the entitlement list. The embedding status, failures, trigger,
pause and resume actions above are checked across databases; a database-scoped
grant for just one database does not open those routes and procedures. A catalog
that v1.5.6 or an earlier version has stored does not contain `embedding.pause`
and `embedding.resume`: grant them to a role, also to `admin`, before the first
use. For Heimdall routes, see the
`dbms.heimdall.*` actions returned by `GET /auth/fgac/catalog`.

Caller-initiated embedding retries and regeneration use the caller's current
operation and graph grants. The worker checks access to the input fields
before it contacts the provider and checks access again before publishing the
vector. An interrupted caller attempt is parked after restart and can be
requeued by an authorized retry. Existing managed generation continues to
use the database's configured service settings.

Administrators can retrieve the active catalog and revision through
`GET /auth/fgac/catalog` and replace the reusable definitions and assignments
through `PUT /auth/fgac/catalog`. The write accepts the returned revision and the
updated catalog. A stale revision returns `409`; a successful write returns
`204`. Cypher-managed privileges are edited using Cypher privilege commands.

For example, a catalog definition can grant a single property on a single node:

```json
{
  "id": "approved-article-title",
  "action": "graph.node.property.read",
  "scope": {
    "kind": "node",
    "databaseId": "<stable database ID>",
    "entityIds": ["<stable entity handle>"],
    "properties": ["title"]
  }
}
```

Assign that definition's ID to one or more role names in the catalog's
`assignments` object. Add a corresponding traversal grant for the same node,
as well as database access. If present, entity type, entity handle, property,
and predicate selectors all apply. An omitted selector covers that dimension.
Set `"deny": true` to define an explicit denial.

An administrator can resolve a Cypher `elementId()` using
`GET /auth/fgac/entity?element_id=<URL-encoded element ID>` or the lookup in the
editor. Use the returned database ID and entity handle in a definition. An
ordinary property update preserves the handle. Deleting and recreating the
database or entity creates a new identity.

## Manage authorization rules in Cypher 25

An authorization rule grants its assigned roles when its condition evaluates
to true. For example, run the following on the `system` database:

```cypher
CYPHER 25 CREATE AUTH RULE reports_team
  SET CONDITION 'reports' IN abac.native.user_tags();
CYPHER 25 GRANT ROLE report_reader TO AUTH RULE reports_team;
CYPHER 25 SHOW AUTH RULES YIELD name, enabled, roles;
```

Enable `NORNICDB_FGAC_NATIVE_TAGS=true` when using native tags in conditions.
Use `ALTER AUTH RULE ... SET ENABLED false` to suspend a rule and
`REVOKE ROLE ... FROM AUTH RULE ...` to remove one of its assignments.
The built-in administrator can delegate rule-management privileges individually.

## Link users to the configured OAuth provider

Cypher `CREATE USER` requires fine-grained access control. With FGAC off,
an administrator with `user_manage` can create a native account through
[`POST /auth/users`](../compliance/rbac.md).

Set `NORNICDB_FGAC_REQUIRE_LOCAL_USER=true` together with the existing OAuth
settings to require a local account linked to the verified provider subject.
Set `NORNICDB_FGAC_OIDC_PROVIDER` to the provider name used in Cypher. The
default name is `oidc`. For example:

```cypher
CREATE USER analyst
  SET AUTH 'oidc-work' { SET ID 'employee-12' };
SHOW USERS WITH AUTH YIELD user, provider, auth WHERE user = 'analyst';
```

Without `NORNICDB_FGAC_REQUIRE_LOCAL_USER`, a person whose subject is linked in
this way signs in to that account, and everybody else gets an account of their
own at the first sign-in. That account is linked under the issuer
(`NORNICDB_OAUTH_ISSUER`, without a slash at its end) as the provider's name,
and so is one that `PUT /auth/users/{username}` with `oauth_subject` links.
Each change of an account's providers, by `SET AUTH`, `REMOVE
AUTH` or `oauth_subject`, and `RENAME USER` end all tokens of the account.
`SET AUTH` adds its link beside one by issuer, and then both people can sign in:
`SHOW USERS WITH AUTH` shows both, and `REMOVE AUTH '<issuer>'` removes the other.
The reverse is refused: `oauth_subject` changes nothing while a link by name opens
the account. To
admit these accounts with `NORNICDB_FGAC_REQUIRE_LOCAL_USER=true` too, set
`NORNICDB_FGAC_OIDC_PROVIDER` to the issuer. `oauth_subject` needs the privilege
`dbms.user.auth.set`. See
[Users of an identity provider](../compliance/rbac.md#users-of-an-identity-provider).

Set `NORNICDB_FGAC_OIDC_ATTRIBUTES` to a comma-separated list of verified
profile fields to make those fields available to `abac.oidc.user_attribute()`.
Only the configured fields enter the session. Configure this list before users
sign in to evaluate rules against those fields. The linked account supplies
local roles, tags, and account state.

### Before you point a provider name at another issuer

A link that `SET AUTH '<name>'` wrote belongs to the provider of that name, not to
its address. If you change `NORNICDB_OAUTH_ISSUER` and keep
`NORNICDB_FGAC_OIDC_PROVIDER`, all these links go on. Subjects are unique only
within one issuer, so somebody else at the new issuer may have the subject of a
linked person, and gets that person's account.

When the new issuer has other people, retire the links first. Either give it a name
of its own in `NORNICDB_FGAC_OIDC_PROVIDER`; links of the old name then open nothing.
Or find the links and replace them:

```cypher
SHOW USERS WITH AUTH YIELD user, provider, auth WHERE provider = 'oidc-work';
ALTER USER analyst SET AUTH 'oidc-work' { SET ID 'new-subject' };
```

`REMOVE AUTH 'oidc-work'` removes a link without a successor. An account needs at
least one provider, so this is refused for one that has neither a password nor
another link. Links by issuer need none of this: they never apply to another
issuer.

## Impersonation over Bolt and HTTP

For Bolt, use the official driver's impersonated-user session option. For
the HTTP Query API, send `impersonatedUser` on auto-commit or when opening
a transaction. The authenticated account must hold `IMPERSONATE` for the
selected account. Query execution then uses the selected account's graph
permissions, and the transaction remains owned by the authenticated account.
Requests to continue the transaction use that same actor's authentication.
Audit events identify both accounts.

NornicDB defaults to the Neo4j 5.26 Query API response contract. Set
`server.query_api_compatibility` to `"2026.10"` in YAML, or set
`NORNICDB_QUERY_API_COMPATIBILITY=2026.10` to use the current response
contract. On an impersonation denial, the 5.26 profile returns HTTP 400
and the 2026.10 profile returns HTTP 401 for `Security.Forbidden`. The
2026.10 profile also returns query type and elapsed result timings for
successful statements. The profile affects response formatting. Both
profiles use the same authorization checks.

## Data paths and compatibility

HTTP, Bolt, GraphQL, MCP, and Qdrant operations bind to the principal's active
policy revision. Policy changes invalidate retained search pages and Bolt
results. An auto-commit Bolt write has already been stored when `RUN` succeeds.
If access changes before its result rows are fetched, `PULL` withholds those
rows and returns the non-retryable
`Neo.ClientError.Security.CommittedResultWithheld` status. Reconcile the write
before retrying it. Reads and uncommitted explicit transactions still return
`Security.Forbidden` when their policy changes. Search uses shared indexes and
filters candidates and result properties using the caller's policy. An FGAC
request against a remote composite constituent requires a
trusted policy-aware execution path, so local FGAC refuses remote graph
execution. Scoped policies still apply on local constituents.

`database.cdc.read` permits access to a database's retained change feed,
including the historical values it records. Grant it to roles intended to read
that entire feed. History queries and REST graph snapshots instead project
entities and properties using the caller's policy.

The [Enterprise comparison harness](../../testing/cypher/fgac/README.md) checks
documented Bolt behavior against pinned Neo4j Enterprise 5.26 LTS and current
Enterprise releases. NornicDB actions, reusable role assignments, and exact
entity handles are NornicDB extensions.
