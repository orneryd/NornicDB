import type { FgacEffectiveRules } from "./fgacEffectiveRules";
import {extractNodeFromResult} from "./nodeUtils";
import {parseMetrics,type MetricsSnapshot} from './monitoring';
// NornicDB API Client

// neo4j-driver ships a `browser` field in its package.json that swaps
// the package's node-internal channel for the browser channel at bundle
// time (Rolldown under Vite 8 needs an explicit plugin — see
// vite.config.ts). The driver's URL parser still only accepts the
// canonical Bolt schemes (bolt / bolt+s / neo4j / neo4j+s); the
// browser channel is what turns those into WebSocket frames on the
// wire, so this single import is enough as long as the channel swap
// is wired in vite.config.ts.
import neo4j, {
  isInt,
  type AuthToken,
  type Driver,
  type Integer,
  type Session,
} from "neo4j-driver";
import { BASE_PATH, joinBasePath } from "./basePath";

export interface AuthConfig {
  passkeysEnabled?: boolean;
  devLoginEnabled: boolean;
  passwordLoginEnabled?: boolean;
  securityEnabled: boolean;
  oauthProviders: Array<{
    name: string;
    url: string;
    displayName: string;
  }>;
}

export interface DatabaseStats {
  status: string;
  startup?: { phase: string; search_ready_databases: number; search_building_databases: number };
  server: {
    uptime_seconds: number;
    requests: number;
    errors: number;
    active: number;
    version: string;
    commit?: string;
    build_time?: string;
  };
  database: {
    nodes: number;
    edges: number;
  };
}

export interface SearchResult {
  node: {
    id: string;
    labels: string[];
    properties: Record<string, unknown>;
    created_at: string;
  };
  score: number;
  rrf_score?: number;
  vector_rank?: number;
  bm25_rank?: number;
}

export interface GraphNodePayload {
  id: string;
  labels: string[];
  properties: Record<string, unknown>;
  score?: number;
  status?: string;
}

export interface GraphEdgePayload {
  id: string;
  source: string;
  target: string;
  type: string;
  properties?: Record<string, unknown>;
  semantic?: boolean;
  status?: string;
}

export interface GraphMetaPayload {
  database: string;
  generated_from: string;
  depth?: number;
  as_of?: string;
  compare_to?: string;
  node_count: number;
  edge_count: number;
  component_count?: number;
  truncated: boolean;
}

export interface GraphPropertyFilter {
  scope?: string;
  property: string;
  value?: string;
}

export interface GraphNeighborhoodResponse {
  nodes: GraphNodePayload[];
  edges: GraphEdgePayload[];
  meta: GraphMetaPayload;
  // Disconnected subgraphs of a filtered result; each entry is a full
  // graph payload so clients can render it with the same code path.
  components?: GraphNeighborhoodResponse[];
}

export interface CypherResponse {
  results: Array<{
    columns: string[];
    data: Array<{
      row: unknown[];
      meta: unknown[];
    }>;
  }>;
  errors?: Array<{
    code: string;
    message: string;
  }>;
}

export interface ReplicationStatus {
  mode: "standalone" | "ha_standby" | "raft" | "multi_region";
  ack_mode?: "async" | "quorum";
  node_id?: string;
  role: string;
  state: string;
  healthy: boolean;
  leader_id?: string;
  voter_count?: number;
  votes_needed?: number;
  region?: string;
  peers?: { id: string; address?: string; healthy: boolean }[];
  sampled_at: string;
  can_record_fence: boolean;
}

export interface FenceObservation {
  peer: string;
  resource: string;
  reference: string;
  powered_off: boolean;
}

export interface ConstituentInfo {
  alias: string;
  databaseName: string;
  type: string; // "local" or "remote"
  accessMode: string; // "read", "write", "read_write"
  uri?: string; // only for remote constituents
}

/** Read the active mode and grants for the signed-in account. */
export async function loadFgacEffectiveRules(): Promise<FgacEffectiveRules> {
  const response = await fetch(joinBasePath(BASE_PATH, "/auth/fgac/effective"), { credentials: "include" });
  if (response.status === 403) {
    const denial = await response.json().catch(() => null);
    if (denial?.errors?.[0]?.code === "Neo.ClientError.Security.CredentialsExpired") {
      return { enforced: true, rules: null };
    }
  }
  if (!response.ok) throw new Error("Failed to load effective access");
  return await response.json() as FgacEffectiveRules;
}

export interface DatabaseInfo {
  name: string;
  status: string;
  default: boolean;
  type?: string; // "standard", "composite", "system"
  constituents?: ConstituentInfo[]; // only for composite databases
  statsPartial?: boolean;
  statsProvenance?: {
    alias: string;
    reachable: boolean;
    nodeCount: number;
    edgeCount: number;
  }[];
  nodeCount: number;
  edgeCount: number;
  nodeStorageBytes?: number;
  managedEmbeddingBytes?: number;
  searchReady?: boolean;
  searchBuilding?: boolean;
  searchInitialized?: boolean;
  searchStrategy?: string;
  searchPhase?: string;
  searchProcessed?: number;
  searchTotal?: number;
  searchRate?: number;
  searchEtaSeconds?: number;
}

/** Stable database identity reported by SHOW DATABASES. */
export interface DatabaseIdentity {
  name: string;
  databaseID: string;
}

export interface DatabaseRow {
  [key: string]: unknown;
  name: string;
  type?: string;
  access?: string;
  role?: string;
  status?: string;
  default?: boolean;
}

export interface MVCCLifecycleDebtKey {
  logical_key: string;
  namespace?: string;
  debt_bytes: number;
  tombstone_depth: number;
  floor_lag_versions: number;
  versions_to_delete: number;
}

export interface MVCCLifecycleNamespaceMetrics {
  compaction_debt_bytes: number;
  compaction_debt_keys: number;
  prunable_bytes_total: number;
  pruned_bytes_total: number;
}

export interface MVCCLifecycleRollup {
  prune_runs: number;
  keys_processed: number;
  versions_deleted: number;
  bytes_freed: number;
  fence_mismatches: number;
  compaction_debt_bytes_max: number;
  compaction_debt_keys_max: number;
}

export interface MVCCLifecycleLastRun {
  keys_processed: number;
  versions_deleted: number;
  bytes_freed: number;
  fence_mismatches: number;
  hot_contention_keys: number;
}

export interface MVCCSnapshotReaderInfo {
  ReaderID?: string;
  Namespace?: string;
  StartTime?: string;
  SnapshotVersion?: {
    CommitTimestamp?: string;
    CommitSequence?: number;
  };
}

export interface MVCCLifecycleStatus {
  database?: string;
  namespace?: string;
  enabled: boolean;
  running?: boolean;
  paused?: boolean;
  automatic?: boolean;
  cycle_interval?: string;
  pressure_band?: string;
  emergency_mode?: boolean;
  mvcc_active_snapshot_readers?: number;
  mvcc_oldest_reader_age_seconds?: number;
  mvcc_bytes_pinned_by_oldest_reader?: number;
  mvcc_compaction_debt_bytes?: number;
  mvcc_compaction_debt_keys?: number;
  mvcc_snapshot_graceful_expirations_total?: number;
  mvcc_snapshot_hard_expirations_total?: number;
  mvcc_prunable_bytes_total?: number;
  mvcc_pruned_bytes_total?: number;
  mvcc_tombstone_chain_max_depth?: number;
  mvcc_floor_lag_versions?: number;
  mvcc_prune_run_duration_seconds?: number;
  mvcc_prune_run_keys_scanned_total?: number;
  mvcc_prune_stale_plan_skips_total?: number;
  last_run?: MVCCLifecycleLastRun;
  per_namespace?: Record<string, MVCCLifecycleNamespaceMetrics>;
  top_debt_keys?: MVCCLifecycleDebtKey[];
  readers?: MVCCSnapshotReaderInfo[];
  rollups?: Record<string, MVCCLifecycleRollup>;
}

export interface MVCCLifecycleDebtResponse {
  database: string;
  limit?: number;
  keys: MVCCLifecycleDebtKey[];
}

export type RetentionCategory =
  | "SYSTEM"
  | "AUDIT"
  | "USER"
  | "ANALYTICS"
  | "BACKUP"
  | "ARCHIVE"
  | "PHI"
  | "PII"
  | "FINANCIAL"
  | "LEGAL";

export interface RetentionPeriod {
  Duration: number;
  Indefinite: boolean;
}

export interface RetentionPolicy {
  id: string;
  name: string;
  category: RetentionCategory;
  retention_period: RetentionPeriod;
  archive_before_delete: boolean;
  archive_path?: string;
  compliance_frameworks?: string[];
  active: boolean;
  created_at?: string;
  updated_at?: string;
  description?: string;
}

export interface RetentionLegalHold {
  id: string;
  description: string;
  matter?: string;
  placed_by: string;
  placed_at?: string;
  expires_at?: string;
  subject_ids?: string[];
  categories?: RetentionCategory[];
  active: boolean;
}

export interface RetentionErasureRequest {
  id: string;
  subject_id: string;
  subject_email?: string;
  requested_at?: string;
  deadline?: string;
  status: "PENDING" | "IN_PROGRESS" | "COMPLETED" | "FAILED" | "PARTIAL";
  items_found: number;
  items_erased: number;
  items_retained: number;
  retained_reason?: string;
  started_at?: string;
  completed_at?: string;
  error?: string;
  subject_notified: boolean;
}

export interface RetentionStatus {
  enabled: boolean;
  policy_count: number;
  hold_count: number;
  erasure_count: number;
  timestamp?: string;
}

export interface DecayProfileBundle {
  Name: string;
  HalfLifeSeconds: number;
  VisibilityThreshold: number;
  ScoreFloor: number;
  Function: string;
  Scope: string;
  DecayEnabled: boolean;
  ScoreFrom: string;
  ScoreFromProperty?: string;
  Enabled: boolean;
}

export interface DecayProfileBinding {
  Name: string;
  TargetLabels?: string[];
  TargetEdgeType?: string;
  IsWildcard: boolean;
  IsEdge: boolean;
  ProfileRef?: string;
  NoDecay?: boolean;
  VisibilityThreshold?: number;
  Order: number;
  Apply: string;
}

export interface PromotionProfileDef {
  Name: string;
  Scope: string;
  Multiplier: number;
  ScoreFloor: number;
  ScoreCap: number;
  Enabled: boolean;
}

export interface PromotionPolicyDef {
  Name: string;
  TargetLabels?: string[];
  TargetEdgeType?: string;
  IsWildcard: boolean;
  IsEdge: boolean;
  Enabled: boolean;
  Apply: string;
}

export interface ScoringResolution {
  TargetID: string;
  TargetScope: string;
  ResolvedDecayProfileID: string;
  ResolvedScoreFrom: string;
  ResolutionSourceChain: string[];
  AppliedDecayProfileNames: string[];
  AppliedPromotionPolicyName: string;
  AppliedPromotionProfileName: string;
  EffectiveRate: number;
  EffectiveThreshold: number;
  EffectiveMultiplier: number;
  BaseScore: number;
  FinalScore: number;
  NoDecay: boolean;
  SuppressionEligible: boolean;
  Explanation: string;
}

export interface KPProfilesResponse {
  bundles: DecayProfileBundle[];
  bindings: DecayProfileBinding[];
  decay_enabled: boolean;
}

export interface KPPoliciesResponse {
  promotion_profiles: PromotionProfileDef[];
  promotion_policies: PromotionPolicyDef[];
}

export interface DeindexWorkItem {
  workItemId: string;
  targetId: string;
  targetScope: string;
  enqueuedAt: number;
  status: string;
}

export interface KPDeindexStatusResponse {
  pending_count: number;
  items: DeindexWorkItem[];
  supported: boolean;
  message?: string;
}

interface DiscoveryResponse {
  bolt_direct?: string;
  bolt_routing?: string;
  bolt_enabled?: boolean;
  transaction: string;
  neo4j_version: string;
  neo4j_edition: string;
  default_database?: string; // NornicDB extension
}

function asString(value: unknown): string {
  return typeof value === "string" ? value : "";
}

// copyConvertedEntries rebuilds a plain object from obj's own enumerable
// entries, converting each value through convert. Object.fromEntries defines
// own data properties instead of assigning them, so a `__proto__` key stays a
// key; plain assignment would swap the result's prototype and drop the key.
function copyConvertedEntries(
  obj: Record<string, unknown>,
  convert: (value: unknown) => unknown,
): Record<string, unknown> {
  const entries = Object.entries(obj).map(
    ([key, value]): [string, unknown] => [key, convert(value)],
  );
  return Object.fromEntries(entries);
}

// neo4jValueToPlain unwraps Bolt-typed values into the UI's entity shape.
// Transaction HTTP rows instead contain properties with separate metadata.
// The neo4j-driver-lite ships its own
// Integer / Node / Relationship / Path classes; the UI's existing
// consumers (parseCypherRows, QueryResultsTable) expect plain JS
// numbers, plain objects, etc. This walks the value tree and substitutes.
function neo4jValueToPlain(v: unknown): unknown {
  if (v === null || v === undefined) {
    return v;
  }
  // neo4j Integer: detected via the driver's isInt() typeguard. Values
  // within Number.MIN_SAFE_INTEGER..MAX_SAFE_INTEGER come back as JS
  // Number; larger ones round-trip as String to avoid precision loss.
  if (isInt(v)) {
    const intValue = v as Integer;
    if (intValue.inSafeRange()) {
      return intValue.toNumber();
    }
    return intValue.toString();
  }
  // Node / Relationship / PathSegment: serialize properties + identity.
  // Surface elementId at the top level so downstream consumers
  // (extractNodeFromResult, the Browser select-button column) can find
  // it without diving into driver-specific fields.
  if (
    typeof v === "object" &&
    v !== null &&
    "properties" in (v as Record<string, unknown>) &&
    "identity" in (v as Record<string, unknown>)
  ) {
    const node = v as {
      identity: unknown;
      elementId?: string;
      labels?: string[];
      type?: string;
      properties: Record<string, unknown>;
      start?: unknown;
      end?: unknown;
      startNodeElementId?: string;
      endNodeElementId?: string;
    };
    const identity = neo4jValueToPlain(node.identity);
    const out: Record<string, unknown> = {
      identity,
      properties: neo4jValueToPlain(node.properties),
    };
    // elementId is the canonical node id on driver v5+; fall back to
    // identity (stringified) when the driver doesn't supply one.
    if (typeof node.elementId === "string" && node.elementId !== "") {
      out.elementId = node.elementId;
    } else if (identity !== null && identity !== undefined) {
      out.elementId = String(identity);
    }
    if (Array.isArray(node.labels)) {
      out.labels = node.labels;
    }
    if (typeof node.type === "string") {
      out.type = node.type;
    }
    if (node.start !== undefined) {
      out.start = neo4jValueToPlain(node.start);
    }
    if (node.end !== undefined) {
      out.end = neo4jValueToPlain(node.end);
    }
    if (typeof node.startNodeElementId === "string") {
      out.startNodeElementId = node.startNodeElementId;
    }
    if (typeof node.endNodeElementId === "string") {
      out.endNodeElementId = node.endNodeElementId;
    }
    return out;
  }
  if (Array.isArray(v)) {
    return v.map(neo4jValueToPlain);
  }
  if (typeof v === "object") {
    return copyConvertedEntries(
      v as Record<string, unknown>,
      neo4jValueToPlain,
    );
  }
  return v;
}

interface TxGraphNode {
  id?: string;
  elementId: string;
  labels?: string[];
  properties?: Record<string, unknown>;
}

interface TxGraphRelationship {
  id?: string;
  elementId: string;
  type?: string;
  startNodeElementId?: string;
  endNodeElementId?: string;
  properties?: Record<string, unknown>;
}

interface TxGraph {
  nodes?: TxGraphNode[];
  relationships?: TxGraphRelationship[];
}

interface TxEntityMeta {
  id?: unknown;
  elementId: string;
  type: "node" | "relationship";
}

interface TxResultRow {
  row?: unknown[];
  meta?: unknown[];
  graph?: TxGraph;
}

interface TxStatementResult {
  columns?: string[];
  data?: TxResultRow[];
}

function isTxEntityMeta(m: unknown): m is TxEntityMeta {
  if (!m || typeof m !== "object" || Array.isArray(m)) {
    return false;
  }
  const meta = m as Record<string, unknown>;
  return (
    (meta.type === "node" || meta.type === "relationship") &&
    typeof meta.elementId === "string"
  );
}

function isTxPointMeta(m: unknown): boolean {
  return (
    !!m &&
    typeof m === "object" &&
    !Array.isArray(m) &&
    (m as Record<string, unknown>).type === "point"
  );
}

// txRowToBoltShape rebuilds a /tx/commit row (requested with
// resultDataContents ["row","graph"]) into the shape neo4jValueToPlain
// produces for Bolt results, so consumers can't tell the transports apart.
//
// The server emits each node/relationship in `row` as its bare property map
// and appends one `meta` entry per leaf value, walking lists in order and map
// values in key order: null for scalars, {id, elementId, type} for entities,
// {type: "point"} for points, and a nested array for a path. Labels, types and
// endpoints only exist in the per-row `graph`, keyed by elementId. Walking the
// row in that same order keeps the meta cursor aligned. A map whose first
// value is an entity also lines up with an entity meta entry, so an object is
// only treated as the entity when its properties match the graph's copy.
function txRowToBoltShape(
  row: unknown[],
  meta: unknown[] | undefined,
  graph: TxGraph | undefined,
): unknown[] {
  const nodes = new Map<string, TxGraphNode>();
  for (const node of graph?.nodes ?? []) {
    nodes.set(node.elementId, node);
  }
  const relationships = new Map<string, TxGraphRelationship>();
  for (const rel of graph?.relationships ?? []) {
    relationships.set(rel.elementId, rel);
  }

  const toEntity = (
    properties: Record<string, unknown>,
    m: TxEntityMeta,
  ): Record<string, unknown> => {
    if (m.type === "node") {
      const node = nodes.get(m.elementId);
      return {
        identity: m.id,
        elementId: m.elementId,
        labels: node?.labels ?? [],
        properties,
      };
    }
    const rel = relationships.get(m.elementId);
    return {
      identity: m.id,
      elementId: m.elementId,
      type: rel?.type ?? "",
      properties,
      startNodeElementId: rel?.startNodeElementId,
      endNodeElementId: rel?.endNodeElementId,
    };
  };

  const matchesGraphEntity = (value: unknown, m: TxEntityMeta): boolean => {
    const known =
      m.type === "node"
        ? nodes.get(m.elementId)
        : relationships.get(m.elementId);
    if (!known) {
      return true;
    }
    return JSON.stringify(known.properties ?? {}) === JSON.stringify(value);
  };

  const makeWalker = (metas: unknown[]) => {
    let cursor = 0;
    const walk = (value: unknown): unknown => {
      const m = metas[cursor];
      if (Array.isArray(value)) {
        if (Array.isArray(m)) {
          cursor++;
          return toPath(value.map(makeWalker(m)));
        }
        return value.map(walk);
      }
      if (value !== null && typeof value === "object") {
        if (isTxPointMeta(m)) {
          cursor++;
          return value;
        }
        if (isTxEntityMeta(m) && matchesGraphEntity(value, m)) {
          cursor++;
          return toEntity(value as Record<string, unknown>, m);
        }
        return copyConvertedEntries(value as Record<string, unknown>, walk);
      }
      cursor++;
      return value;
    };
    return walk;
  };

  return row.map(makeWalker(Array.isArray(meta) ? meta : []));
}

// toPath mirrors the Bolt Path shape for a path the server sent as an
// alternating node, relationship, node, ... list.
function toPath(entities: unknown[]): Record<string, unknown> {
  const segments: Array<Record<string, unknown>> = [];
  for (let i = 1; i + 1 < entities.length; i += 2) {
    segments.push({
      start: entities[i - 1],
      relationship: entities[i],
      end: entities[i + 1],
    });
  }
  return {
    start: entities[0],
    end: entities[entities.length - 1],
    segments,
    length: segments.length,
  };
}

function boltErrorCode(err: unknown): string | undefined {
  if (err && typeof err === "object" && "code" in err) {
    const code = (err as { code?: unknown }).code;
    return typeof code === "string" ? code : undefined;
  }
  return undefined;
}

// Bolt's equivalent of HTTP 401/403 (Unauthorized, Forbidden, TokenExpired,
// AuthorizationExpired, ...). Retrying over HTTP with the same credentials
// can't succeed, so these are surfaced instead of triggering the fallback.
function isBoltAuthError(err: unknown): boolean {
  return boltErrorCode(err)?.startsWith("Neo.ClientError.Security.") ?? false;
}

// Errors the server reported over a working Bolt connection carry a Neo.*
// status code; anything else (ServiceUnavailable, SessionExpired, WebSocket
// failures) means the transport itself is unusable.
function isBoltServerError(err: unknown): boolean {
  return boltErrorCode(err)?.startsWith("Neo.") ?? false;
}

function boltErrorToResponse(err: unknown): CypherResponse {
  const message = err instanceof Error ? err.message : String(err);
  return {
    results: [],
    errors: [
      {
        code: boltErrorCode(err) ?? "Neo.ClientError.Statement.SyntaxError",
        message,
      },
    ],
  };
}

function asOptionalString(value: unknown): string | undefined {
  const out = asString(value);
  return out ? out : undefined;
}

function asNumber(value: unknown): number {
  return typeof value === "number" && Number.isFinite(value) ? value : 0;
}

function asOptionalNumber(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value)
    ? value
    : undefined;
}

function asBoolean(value: unknown): boolean {
  return value === true;
}

function asStringArray(value: unknown): string[] | undefined {
  if (!Array.isArray(value)) {
    return undefined;
  }
  const strings = value.filter(
    (item): item is string => typeof item === "string",
  );
  return strings.length > 0 ? strings : undefined;
}

function escapeCypherStringLiteral(value: string): string {
  return value.replace(/\\/g, "\\\\").replace(/'/g, "\\'");
}

class NornicDBClient {
  private defaultDatabase: string | null = null;
  // Bolt-over-WebSocket driver state. The driver is constructed lazily
  // on first executeCypher call (after discovery returns ws_direct).
  // We use auth.none() because the WS upgrade itself carries the
  // same-origin cookie (or an Authorization header from a third-party
  // tab); the server reads either and promotes scheme=none HELLO to
  // those claims. Browser drivers can't read HttpOnly cookies, so we
  // never need to surface the JWT in JS — the UA does it for us.
  private boltDriver: Driver | null = null;
  private boltDriverPromise: Promise<Driver> | null = null;
  // Set when discovery reports bolt_enabled=false or the Bolt WebSocket can't
  // be opened (e.g. 7687 isn't reachable behind a proxy that only forwards the
  // HTTP port). Queries then go through /tx/commit until the next logout.
  private boltUnavailable = false;

  // Pre-decoded discovery payload, cached for the same lifetime as
  // defaultDatabase. Used to pick ws_direct vs wss_direct.
  private discovery: DiscoveryResponse | null = null;

  private async parseErrorMessage(
    res: Response,
    fallback: string,
  ): Promise<string> {
    const raw = await res.text().catch(() => "");
    if (raw) {
      try {
        const payload = JSON.parse(raw) as { message?: string; error?: string };
        return payload?.message || payload?.error || raw || fallback;
      } catch {
        return raw;
      }
    }
    return fallback;
  }

  // runCypherOverHttp drives a single Cypher statement through the
  // HTTP /tx/commit endpoint. Faster than Bolt-over-WS for single
  // fire-and-forget queries (1 HTTP round-trip vs multiple Bolt frames).
  // Used by latency-sensitive paths like the traversal demo.
  private async runCypherOverHttp(
    dbName: string,
    statement: string,
    parameters?: Record<string, unknown>,
  ): Promise<CypherResponse> {
    const res = await fetch(
      joinBasePath(BASE_PATH, `/db/${encodeURIComponent(dbName)}/tx/commit`),
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        credentials: "include",
        body: JSON.stringify({
          statements: [{ statement, parameters }],
        }),
      },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        "Cypher request failed",
      );
      return {
        results: [],
        errors: [{ code: "Neo.ClientError.Request.Invalid", message }],
      };
    }
    const json = await res.json();
    return json as CypherResponse;
  }

  // executeCypherOverHttp provides a public HTTP-based Cypher path for
  // latency-sensitive pages (e.g. the traversal demo) where the single
  // HTTP round-trip is measurably faster than Bolt session lifecycle.
  async executeCypherOverHttp(
    dbName: string,
    statement: string,
    parameters?: Record<string, unknown>,
  ): Promise<CypherResponse> {
    return this.runCypherOverHttp(dbName, statement, parameters);
  }

  // runCypher is the transport-agnostic entry point for UI queries: Bolt over
  // WebSocket when the server offers it, otherwise the HTTP /tx/commit
  // endpoint with results reshaped to match Bolt's. Any Bolt failure other
  // than an auth error is retried over HTTP; transport-level failures also
  // pin the client to HTTP until logout.
  private async runCypher(
    dbName: string,
    statement: string,
    parameters?: Record<string, unknown>,
  ): Promise<CypherResponse> {
    if (!this.boltUnavailable) {
      await this.fetchDiscovery();
      if (this.discovery?.bolt_enabled === false) {
        this.boltUnavailable = true;
      }
    }
    if (this.boltUnavailable) {
      return this.runCypherOverHttpBoltShaped(dbName, statement, parameters);
    }
    try {
      return await this.runCypherOverBolt(dbName, statement, parameters);
    } catch (err) {
      if (isBoltAuthError(err)) {
        return boltErrorToResponse(err);
      }
      if (!isBoltServerError(err)) {
        this.boltUnavailable = true;
        await this.discardBoltDriver();
      }
      return this.runCypherOverHttpBoltShaped(dbName, statement, parameters);
    }
  }

  // runCypherOverHttpBoltShaped runs a statement through /tx/commit and
  // rebuilds nodes, relationships and paths into the Bolt result shape (see
  // txRowToBoltShape), so pages behave the same on either transport.
  private async runCypherOverHttpBoltShaped(
    dbName: string,
    statement: string,
    parameters?: Record<string, unknown>,
  ): Promise<CypherResponse> {
    const res = await fetch(
      joinBasePath(BASE_PATH, `/db/${encodeURIComponent(dbName)}/tx/commit`),
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        credentials: "include",
        body: JSON.stringify({
          statements: [
            { statement, parameters, resultDataContents: ["row", "graph"] },
          ],
        }),
      },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        "Cypher request failed",
      );
      return {
        results: [],
        errors: [{ code: "Neo.ClientError.Request.Invalid", message }],
      };
    }
    const json = (await res.json()) as {
      results?: TxStatementResult[];
      errors?: CypherResponse["errors"];
    };
    const errors = json.errors ?? [];
    if (errors.length > 0) {
      return { results: [], errors };
    }
    return {
      results: (json.results ?? []).map((result) => ({
        columns: result.columns ?? [],
        data: (result.data ?? []).map((entry) => ({
          row: txRowToBoltShape(entry.row ?? [], entry.meta, entry.graph),
          meta: [],
        })),
      })),
    };
  }

  // runCypherOverBolt drives a single Cypher statement through the
  // Bolt-over-WS driver and reshapes the result into the same
  // CypherResponse format the UI's parseCypherRows / display layer
  // already consumes. All errors are thrown; runCypher decides whether to
  // surface them or fall back to HTTP.
  //
  // Auth: the WS upgrade carries the same-origin nornicdb_token cookie
  // (browsers attach automatically) or an Authorization: Bearer header
  // if a third-party caller set one; the server promotes the HELLO
  // scheme=none to those claims. See docs/user-guides/connecting-bolt.md.
  //
  // Timeouts: long-running queries are bounded server-side; the driver's
  // connection-acquisition timeout handles connect failures.
  private async runCypherOverBolt(
    dbName: string,
    statement: string,
    parameters?: Record<string, unknown>,
  ): Promise<CypherResponse> {
    const driver = await this.getBoltDriver();
    let session: Session | null = null;
    try {
      session = driver.session({ database: dbName });
      const result = await session.run(
        statement,
        (parameters ?? {}) as Record<string, unknown>,
      );
      // Driver: QueryResult is { records, summary }. keys live on each
      // Record; pull them from the first record (or empty for 0-row results).
      const columns: string[] =
        result.records.length > 0
          ? (result.records[0].keys as string[]).slice()
          : [];
      const data = result.records.map((rec) => {
        const row = columns.map((k) => neo4jValueToPlain(rec.get(k)));
        return { row, meta: [] };
      });
      return {
        results: [{ columns, data }],
      };
    } finally {
      if (session) {
        try {
          await session.close();
        } catch {
          // best-effort
        }
      }
    }
  }

  // Get default database name from discovery endpoint. As a side effect
  // this also caches the full DiscoveryResponse so getBoltDriver can
  // read bolt_direct (and pick its scheme based on the page protocol).
  private async getDefaultDatabase(): Promise<string> {
    if (this.defaultDatabase) {
      return this.defaultDatabase;
    }
    await this.fetchDiscovery();
    return this.defaultDatabase ?? "nornic";
  }

  private async fetchDiscovery(): Promise<DiscoveryResponse | null> {
    if (this.discovery) {
      return this.discovery;
    }
    try {
      const res = await fetch(joinBasePath(BASE_PATH, "/"), {
        credentials: "include",
      });
      if (res.ok) {
        const discovery: DiscoveryResponse = await res.json();
        this.discovery = discovery;
        this.defaultDatabase = discovery.default_database || "nornic";
        return discovery;
      }
    } catch {
      // Fall through to defaults
    }
    this.defaultDatabase = "nornic";
    return null;
  }

  // resolveBoltURL picks the URL the UI hands to neo4j.driver(). The
  // scheme is bolt:// (or bolt+s:// when the page is served over HTTPS
  // so browsers don't refuse a mixed-content upgrade), NOT ws:// / wss://.
  //
  // The full neo4j-driver package validates schemes upfront and only
  // accepts bolt / bolt+s / bolt+ssc / neo4j / neo4j+s / neo4j+ssc;
  // ws:// / wss:// fail with "Unknown scheme: ws". WebSocket transport
  // is selected automatically at runtime when the bundle resolves the
  // browser channel (vite.config.ts wires that), so passing bolt://
  // from the browser still produces a WS upgrade on the wire.
  //
  // Discovery's bolt_direct already carries the correct host:port for
  // this server (port-aware as of the BoltPort config wiring); fall
  // back to window.location.hostname:7687 when discovery is unreachable.
  private resolveBoltURL(): string {
    const usingTLS = window.location.protocol === "https:";
    const discoveryURL = this.discovery?.bolt_direct;
    if (discoveryURL) {
      // Upgrade plain bolt:// to bolt+s:// when the page itself uses
      // HTTPS so the browser permits the connection (mixed content).
      if (usingTLS && discoveryURL.startsWith("bolt://")) {
        return "bolt+s://" + discoveryURL.slice("bolt://".length);
      }
      return discoveryURL;
    }
    const scheme = usingTLS ? "bolt+s" : "bolt";
    return `${scheme}://${window.location.hostname}:7687`;
  }

  // getBoltDriver returns a process-wide singleton Bolt driver. The
  // driver is built lazily so the UI doesn't pay the cost on pages that
  // never run a Cypher query, and so we can defer construction until
  // after discovery has populated this.discovery.
  private async getBoltDriver(): Promise<Driver> {
    if (this.boltDriver) {
      return this.boltDriver;
    }
    if (this.boltDriverPromise) {
      return this.boltDriverPromise;
    }
    this.boltDriverPromise = (async () => {
      await this.fetchDiscovery();
      if (this.discovery?.bolt_enabled === false) {
        throw new Error("Bolt is disabled on this NornicDB server");
      }
      const url = this.resolveBoltURL();
      // Bolt scheme=none. The AuthToken type insists on a credentials
      // field; the wire-protocol scheme=none is just {scheme:"none"}
      // with no payload. Cast through. The actual auth credential
      // travels in the WS upgrade headers (cookie or Authorization);
      // the server reads either and promotes scheme=none HELLO to
      // those claims.
      const noneAuth = { scheme: "none" } as unknown as AuthToken;
      const driver = neo4j.driver(url, noneAuth, {
        userAgent: "nornicdb-ui/0.1",
      });
      this.boltDriver = driver;
      return driver;
    })();
    try {
      return await this.boltDriverPromise;
    } finally {
      this.boltDriverPromise = null;
    }
  }

  // closeBoltDriver tears down the cached driver. Called on logout so
  // a re-login can pick up a fresh cookie without leaking the old
  // session's connections.
  async closeBoltDriver(): Promise<void> {
    this.discovery = null;
    this.boltUnavailable = false;
    await this.discardBoltDriver();
  }

  private async discardBoltDriver(): Promise<void> {
    const driver = this.boltDriver;
    this.boltDriver = null;
    if (driver) {
      try {
        await driver.close();
      } catch {
        // best-effort: a network failure on close is not interesting
      }
    }
  }

  async getAuthConfig(): Promise<AuthConfig> {
    try {
      const res = await fetch(joinBasePath(BASE_PATH, "/auth/config"), {
        credentials: "include",
      });
      if (res.ok) {
        return await res.json();
      }
      // Default config if endpoint doesn't exist
      return {
        devLoginEnabled: false,
        securityEnabled: false,
        oauthProviders: [],
      };
    } catch {
      // Auth disabled by default
      return {
        devLoginEnabled: false,
        securityEnabled: false,
        oauthProviders: [],
      };
    }
  }

  async checkAuth(): Promise<{ authenticated: boolean; user?: string }> {
    try {
      const res = await fetch(joinBasePath(BASE_PATH, "/auth/me"), {
        credentials: "include",
      });
      if (res.ok) {
        const data = await res.json();
        return { authenticated: true, user: data.username };
      }
      return { authenticated: false };
    } catch {
      return { authenticated: false };
    }
  }

  async login(
    username: string,
    password: string,
  ): Promise<{ success: boolean; error?: string }> {
    try {
      const res = await fetch(joinBasePath(BASE_PATH, "/auth/token"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        credentials: "include",
        body: JSON.stringify({ username, password }),
      });

      if (res.ok) {
        return { success: true };
      }

      const data = await res.json().catch(() => ({ message: "Login failed" }));
      return { success: false, error: data.message || "Invalid credentials" };
    } catch {
      return { success: false, error: "Network error" };
    }
  }

  async logout(): Promise<void> {
    const res = await fetch(joinBasePath(BASE_PATH, "/auth/logout"), {
      method: "POST",
      credentials: "include",
    });
    if (!res.ok) throw new Error("Sign out failed");
    // Tear down the Bolt driver so the next login uses a fresh cookie.
    await this.closeBoltDriver();
  }

  async getHealth(signal?: AbortSignal): Promise<{ status: string; time: string }> {
    const res = await fetch(joinBasePath(BASE_PATH, "/health"), { cache: "no-store", signal });
    if (!res.ok) throw new Error(`Health unavailable (HTTP ${res.status})`);
    return await res.json();
  }

  async getStatus(signal?:AbortSignal): Promise<DatabaseStats> {
    const res = await fetch(joinBasePath(BASE_PATH, "/status"),{cache:'no-store',credentials:'include',signal});
    if (!res.ok) throw Object.assign(new Error(`Server status unavailable (HTTP ${res.status})`),{status:res.status});
    return await res.json();
  }

  async getReplicationStatus(signal?: AbortSignal): Promise<ReplicationStatus> {
    const res = await fetch(joinBasePath(BASE_PATH, "/admin/replication"), {
      cache: "no-store", credentials: "include", signal,
    });
    if (res.status === 401 || res.status === 403) {
      throw new Error("Sign in as a server administrator to view replication.");
    }
    if (!res.ok) throw new Error("Replication status is unavailable. Refresh to try again.");
    return await res.json();
  }

  async recordFenceObservation(input: FenceObservation): Promise<{ recorded_at: string }> {
    const res = await fetch(joinBasePath(BASE_PATH, "/admin/replication/fence-observations"), {
      method: "POST",
      credentials: "include",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(input),
    });
    if (res.status === 409) throw new Error("The standby or its peer changed. Refresh and check the target.");
    if (res.status === 503) throw new Error("A file-backed audit log is required. Enable audit logging and refresh.");
    if (res.status === 401 || res.status === 403) throw new Error("Sign in as a server administrator to record the observation.");
    if (!res.ok) throw new Error("The audit log did not confirm the record. Check the log before submitting again.");
    return await res.json();
  }

  async getMonitoringMetrics(signal?:AbortSignal):Promise<MetricsSnapshot> {
    const res=await fetch(joinBasePath(BASE_PATH,'/metrics'),{cache:'no-store',credentials:'include',signal});
    if(!res.ok)throw Object.assign(new Error(`Metrics unavailable (HTTP ${res.status})`),{status:res.status});
    const snapshot=parseMetrics(await res.text());
    const scope=res.headers.get('X-NornicDB-Metrics-Scope');
    if(scope==='server'||scope==='database')snapshot.scope=scope;
    return snapshot;
  }

  async search(
    query: string,
    limit: number = 10,
    labels?: string[],
    database?: string,
  ): Promise<SearchResult[]> {
    const body: {
      query: string;
      limit: number;
      labels?: string[];
      database?: string;
    } = {
      query,
      limit,
      labels,
    };
    if (database != null && database !== "") {
      body.database = database;
    }
    const res = await fetch(joinBasePath(BASE_PATH, "/nornicdb/search"), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      credentials: "include",
      body: JSON.stringify(body),
    });
    if (!res.ok) {
      if (res.status === 503) {
        throw new Error("Search is warming up. Please try again in a moment.");
      }
      const message = await this.parseErrorMessage(
        res,
        `Search failed (${res.status})`,
      );
      throw new Error(message);
    }
    return await res.json();
  }

  async findSimilar(
    nodeId: string,
    limit: number = 10,
    database?: string,
  ): Promise<SearchResult[]> {
    const body: { node_id: string; limit: number; database?: string } = {
      node_id: nodeId,
      limit,
    };
    if (database != null && database !== "") {
      body.database = database;
    }
    const res = await fetch(joinBasePath(BASE_PATH, "/nornicdb/similar"), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      credentials: "include",
      body: JSON.stringify(body),
    });
    if(!res.ok)throw new Error(await this.parseErrorMessage(res, `Similar search failed (${res.status})`));
    return await res.json();
  }

  // searchNodes runs the hybrid RRF search (vector + BM25 fused by
  // reciprocal rank) through /nornicdb/search and normalizes the flat
  // response items into the same SearchResult shape as /nornicdb/similar.
  async searchNodes(
    query: string,
    limit: number = 10,
    database?: string,
  ): Promise<SearchResult[]> {
    const res = await fetch(joinBasePath(BASE_PATH, "/nornicdb/search"), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      credentials: "include",
      body: JSON.stringify({
        query,
        limit,
        database: database != null && database !== "" ? database : undefined,
      }),
    });
    if (!res.ok) {
      if (res.status === 503) {
        throw new Error("Search is warming up. Please try again in a moment.");
      }
      const message = await this.parseErrorMessage(
        res,
        `Search failed (${res.status})`,
      );
      throw new Error(message);
    }
    const payload = await res.json();
    const raw: unknown[] = Array.isArray(payload)
      ? payload
      : payload.results ?? [];
    return raw.map((item: unknown) => {
      const flat = item as {
        id?: string;
        nodeId?: string;
        labels?: string[];
        title?: string;
        properties?: Record<string, unknown>;
        score?: number;
        rrf_score?: number;
        vector_rank?: number;
        bm25_rank?: number;
        node?: { id: string; labels: string[]; properties: Record<string, unknown> };
      };
      const properties = flat.properties ?? flat.node?.properties ?? {};
      return {
        node: {
          id:
            properties.id != null
              ? String(properties.id)
              : flat.node?.id ?? flat.nodeId ?? flat.id ?? "",
          labels: flat.labels ?? flat.node?.labels ?? [],
          properties,
          created_at: "",
        },
        score: flat.score ?? 0,
        rrf_score: flat.rrf_score,
        vector_rank: flat.vector_rank,
        bm25_rank: flat.bm25_rank,
      };
    });
  }

  async executeCypher(
    statement: string,
    parameters?: Record<string, unknown>,
    database?: string,
  ): Promise<CypherResponse> {
    const dbName =
      database != null && database !== ""
        ? database
        : await this.getDefaultDatabase();
    return this.runCypher(dbName, statement, parameters);
  }

  async getResolvedDatabaseName(database?: string): Promise<string> {
    return database != null && database !== ""
      ? database
      : await this.getDefaultDatabase();
  }

  async getGraphNeighborhood(options: {
    nodeIds: string[];
    depth?: number;
    limit?: number;
    labels?: string[];
    relationshipTypes?: string[];
    direction?: "out" | "in" | "both";
    includeNames?: string[];
    excludeNames?: string[];
    includeProperties?: GraphPropertyFilter[];
    excludeProperties?: GraphPropertyFilter[];
    excludeLabels?: string[];
    excludeRelationshipTypes?: string[];
    database?: string;
  }): Promise<GraphNeighborhoodResponse> {
    const dbName = await this.getResolvedDatabaseName(options.database);
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/nornicdb/graph/${encodeURIComponent(dbName)}/neighborhood`,
      ),
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        credentials: "include",
        body: JSON.stringify({
          node_ids: options.nodeIds,
          depth: options.depth,
          limit: options.limit,
          labels: options.labels,
          relationship_types: options.relationshipTypes,
          direction: options.direction,
          include_names: options.includeNames,
          exclude_names: options.excludeNames,
          include_properties: options.includeProperties,
          exclude_properties: options.excludeProperties,
          exclude_labels: options.excludeLabels,
          exclude_relationship_types: options.excludeRelationshipTypes,
        }),
      },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Graph neighborhood request failed (${res.status})`,
      );
      throw new Error(message);
    }
    return (await res.json()) as GraphNeighborhoodResponse;
  }

  async executeCypherOnDatabase(
    dbName: string,
    statement: string,
    parameters?: Record<string, unknown>,
  ): Promise<CypherResponse> {
    return this.runCypher(dbName, statement, parameters);
  }

  async executeSystemCypher(
    statement: string,
    parameters?: Record<string, unknown>,
  ): Promise<CypherResponse> {
    return this.executeCypherOnDatabase("system", statement, parameters);
  }

  async getDatabaseInfo(name: string, signal?: AbortSignal): Promise<DatabaseInfo> {
    const res = await fetch(
      joinBasePath(BASE_PATH, `/db/${encodeURIComponent(name)}`),
      {
        method: "GET",
        headers: { "Content-Type": "application/json" },
        credentials: "include",
        signal,
      },
    );

    if (!res.ok) {
      const error = await res
        .json()
        .catch(() => ({ message: "Failed to get database info" }));
      throw new Error(error.message || "Failed to get database info");
    }
    return await res.json();
  }

  private parseCypherRows<T extends Record<string, unknown>>(
    resp: CypherResponse,
  ): T[] {
    const result = resp.results?.[0];
    const columns = result?.columns || [];
    const data = result?.data || [];
    return data.map((d) => {
      const row = d.row || [];
      const out: Record<string, unknown> = {};
      for (let i = 0; i < columns.length; i++) {
        out[columns[i]] = row[i];
      }
      return out as T;
    });
  }

  private assertCypherSuccess(resp: CypherResponse, fallback: string): void {
    if (resp.errors && resp.errors.length > 0) {
      throw new Error(
        resp.errors.map((err) => err.message).join("; ") || fallback,
      );
    }
  }

  /** Reads the database catalog with the columns required by the caller. */
  private async showDatabaseRows(includeIdentity = false): Promise<DatabaseRow[]> {
    const statement = includeIdentity ? "SHOW DATABASES YIELD name, databaseID" : "SHOW DATABASES";
    const resp = await this.executeSystemCypher(statement);
    if (resp.errors && resp.errors.length > 0) {
      throw new Error(resp.errors.map((e) => e.message).join("; "));
    }
    return this.parseCypherRows<DatabaseRow>(resp);
  }

  async listCompositeDatabases(): Promise<string[]> {
    const rows = await this.showDatabaseRows();
    return rows.filter((row) => row.type === "composite" && row.name).map((row) => row.name).sort();
  }

  async listDatabases(): Promise<DatabaseInfo[]> {
    const rows = await this.showDatabaseRows();
    const names = rows
      .map((r) => (typeof r.name === "string" ? r.name : ""))
      .filter((n) => n && n !== "system");

    const infos = await Promise.all(
      names.map(async (name) => {
        try {
          return await this.getDatabaseInfo(name);
        } catch {
          return null;
        }
      }),
    );

    return infos.filter((x): x is DatabaseInfo => Boolean(x));
  }

  /**
   * Returns each database's name with the persisted ID SHOW DATABASES reports,
   * including the system database. Fine-grained entitlement scopes must
   * reference these stable IDs instead of names or list positions.
   */
  async listDatabaseIdentities(): Promise<DatabaseIdentity[]> {
    const rows = await this.showDatabaseRows(true);
    return rows
      .map((row) => ({
        name: typeof row.name === "string" ? row.name : "",
        databaseID: typeof row.databaseID === "string" ? row.databaseID : "",
      }))
      .filter((database) => database.name !== "" && database.databaseID !== "");
  }

  /** Returns database names for the query dropdown (user-visible DBs, excludes system). */
  async listDatabaseNames(): Promise<string[]> {
    const list = await this.listDatabases();
    return list.map((d) => d.name);
  }

  private quoteCypherIdentifier(identifier: string): string {
    // Cypher uses backticks for identifier quoting; escape embedded backticks by doubling them.
    // Example: db name `a`b` => `a``b`
    return `\`${identifier.split("`").join("``")}\``;
  }

  private validateDatabaseName(name: string): string {
    const trimmed = name.trim();
    if (!trimmed) {
      throw new Error("Database name is required");
    }
    if (trimmed.includes(":")) {
      throw new Error("Database name cannot include ':'");
    }
    if (trimmed.startsWith("_")) {
      throw new Error("Database name cannot start with '_'");
    }
    return trimmed;
  }

  async createDatabase(name: string, storage?: "isolated" | "shared"): Promise<void> {
    const dbName = this.validateDatabaseName(name);
    const options = storage === "isolated" || storage === "shared"
      ? ` OPTIONS {storage: '${storage}'}`
      : "";
    const resp = await this.executeSystemCypher(
      `CREATE DATABASE ${this.quoteCypherIdentifier(dbName)}${options}`,
    );
    if (resp.errors && resp.errors.length > 0) {
      throw new Error(resp.errors.map((e) => e.message).join("; "));
    }
  }

  async dropDatabase(name: string): Promise<void> {
    const dbName = this.validateDatabaseName(name);
    const resp = await this.executeSystemCypher(
      `DROP DATABASE ${this.quoteCypherIdentifier(dbName)}`,
    );
    if (resp.errors && resp.errors.length > 0) {
      throw new Error(resp.errors.map((e) => e.message).join("; "));
    }
  }

  async deleteNodes(
    nodeIds: string[],
    database?: string,
  ): Promise<{ success: boolean; deleted: number; errors: string[] }> {
    if (nodeIds.length === 0) {
      return { success: true, deleted: 0, errors: [] };
    }

    const dbName =
      database != null && database !== ""
        ? database
        : await this.getDefaultDatabase();

    try {
      // First, verify the nodes exist before deleting (safety check)
      const verifyStatement = `MATCH (n) WHERE id(n) IN $ids RETURN id(n) as nodeId, elementId(n) as elementId`;
      const verifyResult = await this.runCypher(
        dbName,
        verifyStatement,
        { ids: nodeIds },
      );
      const foundCount = verifyResult.results[0]?.data?.length || 0;

      if (foundCount === 0) {
        return {
          success: false,
          deleted: 0,
          errors: [
            `None of the requested nodes were found. ` +
              `Requested IDs: ${nodeIds.join(", ")}. ` +
              `This may indicate the nodes were already deleted or the IDs are incorrect.`,
          ],
        };
      }

      if (foundCount !== nodeIds.length) {
        return {
          success: false,
          deleted: 0,
          errors: [
            `Only ${foundCount} of ${nodeIds.length} requested nodes were found. ` +
              `Requested IDs: ${nodeIds.join(", ")}. ` +
              `Some nodes may not exist.`,
          ],
        };
      }

      // Use bulk delete with id(n) IN $ids - verified by unit tests to work correctly
      // This is much more efficient than deleting one by one
      // The UI extracts internal IDs from elementId, which id(n) matches perfectly
      const statement = `MATCH (n) WHERE id(n) IN $ids DETACH DELETE n RETURN count(n) as deleted`;
      const parameters = { ids: nodeIds };

      const result = await this.runCypher(
        dbName,
        statement,
        parameters,
      );

      if (result.errors && result.errors.length > 0) {
        return {
          success: false,
          deleted: 0,
          errors: result.errors.map((e) => e.message),
        };
      }

      const deleted = (result.results[0]?.data[0]?.row[0] as number) || 0;

      // CRITICAL: If more nodes were deleted than requested, this is a serious bug
      // The WHERE clause should have filtered correctly - this indicates a query issue
      if (deleted > nodeIds.length) {
        return {
          success: false,
          deleted,
          errors: [
            `CRITICAL: Expected to delete ${nodeIds.length} nodes, but ${deleted} were deleted. ` +
              `This indicates the WHERE clause did not filter correctly. ` +
              `Requested IDs: ${nodeIds.join(", ")}`,
          ],
        };
      }

      // If fewer nodes were deleted, some may not exist
      if (deleted < nodeIds.length) {
        return {
          success: false,
          deleted,
          errors: [
            `Expected to delete ${nodeIds.length} nodes, but only ${deleted} were deleted. ` +
              `Some nodes may not exist. Requested IDs: ${nodeIds.join(", ")}`,
          ],
        };
      }

      return {
        success: true,
        deleted,
        errors: [],
      };
    } catch (err) {
      return {
        success: false,
        deleted: 0,
        errors: [err instanceof Error ? err.message : "Unknown error"],
      };
    }
  }

  async updateNodeProperties(
    nodeId: string,
    properties: Record<string, unknown>,
    database?: string,
    removedProperties: string[] = [],
  ): Promise<{ success: boolean; error?: string; node?: GraphNodePayload }> {
    const dbName =
      database != null && database !== ""
        ? database
        : await this.getDefaultDatabase();

    const quoteProperty = (key: string) => "`" + key.replace(/`/g, "``") + "`";
    // Build SET and REMOVE clauses for this explicit edit session.
    const setParts: string[] = [];
    const parameters: Record<string, unknown> = { nodeId };
    let paramIndex = 0;

    for (const [key, value] of Object.entries(properties)) {
      const paramName = `p${paramIndex}`;
      setParts.push(`n.${quoteProperty(key)} = $${paramName}`);
      parameters[paramName] = value;
      paramIndex++;
    }

    if (setParts.length === 0 && removedProperties.length === 0) {
      return { success: true };
    }

    const setClause = setParts.length ? ` SET ${setParts.join(", ")}` : "";
    const removeClause = removedProperties.length ? ` REMOVE ${removedProperties.map(key=>`n.${quoteProperty(key)}`).join(", ")}` : "";
    const statement = `MATCH (n) WHERE id(n) = $nodeId OR n.id = $nodeId${setClause}${removeClause} RETURN n`;

    try {
      const result = await this.runCypher(
        dbName,
        statement,
        parameters,
      );

      if (result.errors && result.errors.length > 0) {
        return {
          success: false,
          error: result.errors.map((e) => e.message).join("; "),
        };
      }

      const cells = result.results?.[0]?.data?.[0]?.row ?? [];
      const node = cells.map(cell=>cell && typeof cell === 'object' ? extractNodeFromResult(cell as Record<string,unknown>) : null).find(value=>value!==null);
      if(!node)return {success:false,error:'The record was not found. Refresh the workspace before trying again.'};
      return { success: true, node };
    } catch (err) {
      return {
        success: false,
        error: err instanceof Error ? err.message : "Failed to update node",
      };
    }
  }

  /** Per-database config: overrides and effective (admin only). */
  async getDatabaseConfig(dbName: string): Promise<{
    overrides: Record<string, string>;
    effective: Record<string, string>;
  }> {
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/databases/${encodeURIComponent(dbName)}/config`,
      ),
      { credentials: "include" },
    );
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      throw new Error(err.message ?? `Failed to load config: ${res.status}`);
    }
    return res.json();
  }

  /** Save per-database config overrides (admin only). */
  async putDatabaseConfig(
    dbName: string,
    overrides: Record<string, string>,
  ): Promise<{
    overrides: Record<string, string>;
    rebuildTriggered?: boolean;
  }> {
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/databases/${encodeURIComponent(dbName)}/config`,
      ),
      {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        credentials: "include",
        body: JSON.stringify({ overrides }),
      },
    );
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      throw new Error(err.message ?? `Failed to save config: ${res.status}`);
    }
    return res.json();
  }

  /** Apply only these overrides without replacing unrelated configuration. */
  async patchDatabaseConfig(dbName:string, overrides:Record<string,string>):Promise<{effective:Record<string,string>;overrides:Record<string,string>;pendingRestart:boolean}> {
    const res=await fetch(joinBasePath(BASE_PATH,`/admin/databases/${encodeURIComponent(dbName)}/config`),{method:'PATCH',credentials:'include',headers:{'Content-Type':'application/json'},body:JSON.stringify({overrides})});
    if(!res.ok){const error=await res.json().catch(()=>({}));throw new Error(error.message??`Failed to save config: ${res.status}`);}
    return res.json();
  }

  /** Allowed per-DB config keys with type and category (admin only). */
  async getDatabaseConfigKeys(): Promise<
    Array<{ key: string; type: string; category: string }>
  > {
    const res = await fetch(
      joinBasePath(BASE_PATH, "/admin/databases/config/keys"),
      { credentials: "include" },
    );
    if (!res.ok) throw new Error("Failed to load config keys");
    return res.json();
  }

  async getDatabaseLifecycleStatus(
    dbName: string,
  ): Promise<MVCCLifecycleStatus> {
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/databases/${encodeURIComponent(dbName)}/mvcc/status`,
      ),
      {
        credentials: "include",
      },
    );
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      throw new Error(
        err.message ?? `Failed to load lifecycle status: ${res.status}`,
      );
    }
    return res.json();
  }

  async getDatabaseLifecycleDebt(
    dbName: string,
    limit: number,
  ): Promise<MVCCLifecycleDebtResponse> {
    const query = new URLSearchParams({ limit: String(limit) });
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/databases/${encodeURIComponent(dbName)}/mvcc/debt?${query.toString()}`,
      ),
      {
        credentials: "include",
      },
    );
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      throw new Error(
        err.message ?? `Failed to load lifecycle debt: ${res.status}`,
      );
    }
    return res.json();
  }

  async triggerDatabaseLifecyclePrune(
    dbName: string,
  ): Promise<{ status: string; database: string }> {
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/databases/${encodeURIComponent(dbName)}/mvcc/prune`,
      ),
      {
        method: "POST",
        credentials: "include",
      },
    );
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      throw new Error(err.message ?? `Failed to trigger prune: ${res.status}`);
    }
    return res.json();
  }

  async pauseDatabaseLifecycle(
    dbName: string,
  ): Promise<{ status: string; database: string }> {
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/databases/${encodeURIComponent(dbName)}/mvcc/pause`,
      ),
      {
        method: "POST",
        credentials: "include",
      },
    );
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      throw new Error(
        err.message ?? `Failed to pause lifecycle: ${res.status}`,
      );
    }
    return res.json();
  }

  async resumeDatabaseLifecycle(
    dbName: string,
  ): Promise<{ status: string; database: string }> {
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/databases/${encodeURIComponent(dbName)}/mvcc/resume`,
      ),
      {
        method: "POST",
        credentials: "include",
      },
    );
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      throw new Error(
        err.message ?? `Failed to resume lifecycle: ${res.status}`,
      );
    }
    return res.json();
  }

  async setDatabaseLifecycleSchedule(
    dbName: string,
    interval: string,
  ): Promise<MVCCLifecycleStatus> {
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/databases/${encodeURIComponent(dbName)}/mvcc/schedule`,
      ),
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        credentials: "include",
        body: JSON.stringify({ interval }),
      },
    );
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      throw new Error(
        err.message ?? `Failed to update lifecycle schedule: ${res.status}`,
      );
    }
    return res.json();
  }

  async getRetentionStatus(): Promise<RetentionStatus> {
    const res = await fetch(
      joinBasePath(BASE_PATH, "/admin/retention/status"),
      {
        credentials: "include",
      },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to load retention status: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async listRetentionPolicies(): Promise<RetentionPolicy[]> {
    const res = await fetch(
      joinBasePath(BASE_PATH, "/admin/retention/policies"),
      { credentials: "include" },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to load retention policies: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async createRetentionPolicy(
    policy: RetentionPolicy,
  ): Promise<RetentionPolicy> {
    const res = await fetch(
      joinBasePath(BASE_PATH, "/admin/retention/policies"),
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        credentials: "include",
        body: JSON.stringify(policy),
      },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to create retention policy: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async updateRetentionPolicy(
    id: string,
    policy: RetentionPolicy,
  ): Promise<RetentionPolicy> {
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/retention/policies/${encodeURIComponent(id)}`,
      ),
      {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        credentials: "include",
        body: JSON.stringify(policy),
      },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to update retention policy: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async deleteRetentionPolicy(
    id: string,
  ): Promise<{ status: string; id: string }> {
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/retention/policies/${encodeURIComponent(id)}`,
      ),
      {
        method: "DELETE",
        credentials: "include",
      },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to delete retention policy: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async loadDefaultRetentionPolicies(): Promise<{
    loaded: number;
    skipped: number;
    errors: string[];
    total: number;
  }> {
    const res = await fetch(
      joinBasePath(BASE_PATH, "/admin/retention/policies/defaults"),
      {
        method: "POST",
        credentials: "include",
      },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to load default retention policies: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async listRetentionHolds(): Promise<RetentionLegalHold[]> {
    const res = await fetch(joinBasePath(BASE_PATH, "/admin/retention/holds"), {
      credentials: "include",
    });
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to load retention holds: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async createRetentionHold(
    hold: RetentionLegalHold,
  ): Promise<RetentionLegalHold> {
    const res = await fetch(joinBasePath(BASE_PATH, "/admin/retention/holds"), {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      credentials: "include",
      body: JSON.stringify(hold),
    });
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to create retention hold: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async releaseRetentionHold(
    id: string,
  ): Promise<{ status: string; id: string }> {
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/retention/holds/${encodeURIComponent(id)}`,
      ),
      {
        method: "DELETE",
        credentials: "include",
      },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to release retention hold: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async listRetentionErasures(): Promise<RetentionErasureRequest[]> {
    const res = await fetch(
      joinBasePath(BASE_PATH, "/admin/retention/erasures"),
      { credentials: "include" },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to load retention erasure requests: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async createRetentionErasureRequest(payload: {
    subject_id: string;
    subject_email?: string;
  }): Promise<RetentionErasureRequest> {
    const res = await fetch(
      joinBasePath(BASE_PATH, "/admin/retention/erasures"),
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        credentials: "include",
        body: JSON.stringify(payload),
      },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to create retention erasure request: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async processRetentionErasure(id: string): Promise<RetentionErasureRequest> {
    const res = await fetch(
      joinBasePath(
        BASE_PATH,
        `/admin/retention/erasures/${encodeURIComponent(id)}/process`,
      ),
      {
        method: "POST",
        credentials: "include",
      },
    );
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to process retention erasure request: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async triggerRetentionSweep(): Promise<{ status: string }> {
    const res = await fetch(joinBasePath(BASE_PATH, "/admin/retention/sweep"), {
      method: "POST",
      credentials: "include",
    });
    if (!res.ok) {
      const message = await this.parseErrorMessage(
        res,
        `Failed to trigger retention sweep: ${res.status}`,
      );
      throw new Error(message);
    }
    return res.json();
  }

  async getKnowledgePolicyProfiles(
    database?: string,
  ): Promise<KPProfilesResponse> {
    const dbName = await this.getResolvedDatabaseName(database);
    const [profilesResp, infoResp] = await Promise.all([
      this.executeCypherOnDatabase(
        dbName,
        "CALL kp.profiles()",
      ),
      this.executeCypherOnDatabase(
        dbName,
        "CALL kp.info()",
      ),
    ]);
    this.assertCypherSuccess(
      profilesResp,
      "Failed to load knowledge policy profiles",
    );
    this.assertCypherSuccess(infoResp, "Failed to load knowledge policy info");

    const rows = this.parseCypherRows<Record<string, unknown>>(profilesResp);
    const infoRows = this.parseCypherRows<Record<string, unknown>>(infoResp);
    const bundles: DecayProfileBundle[] = [];
    const bindings: DecayProfileBinding[] = [];

    for (const row of rows) {
      const kind = asString(row.kind);
      if (kind === "bundle") {
        bundles.push({
          Name: asString(row.Name),
          HalfLifeSeconds: asNumber(row.HalfLifeSeconds),
          VisibilityThreshold: asNumber(row.VisibilityThreshold),
          ScoreFloor: asNumber(row.ScoreFloor),
          Function: asString(row.Function),
          Scope: asString(row.Scope),
          DecayEnabled: asBoolean(row.DecayEnabled),
          ScoreFrom: asString(row.ScoreFrom),
          ScoreFromProperty: asOptionalString(row.ScoreFromProperty),
          Enabled: asBoolean(row.Enabled),
        });
        continue;
      }
      if (kind === "binding") {
        bindings.push({
          Name: asString(row.Name),
          TargetLabels: asStringArray(row.TargetLabels),
          TargetEdgeType: asOptionalString(row.TargetEdgeType),
          IsWildcard: asBoolean(row.IsWildcard),
          IsEdge: asBoolean(row.IsEdge),
          ProfileRef: asOptionalString(row.ProfileRef),
          NoDecay: asBoolean(row.NoDecay),
          VisibilityThreshold: asOptionalNumber(row.VisibilityThreshold),
          Order: asNumber(row.Order),
          Apply: asString(row.Apply),
        });
      }
    }

    return {
      bundles,
      bindings,
      decay_enabled: asBoolean(infoRows[0]?.enabled),
    };
  }

  async getKnowledgePolicyPolicies(
    database?: string,
  ): Promise<KPPoliciesResponse> {
    const dbName = await this.getResolvedDatabaseName(database);
    const resp = await this.executeCypherOnDatabase(
      dbName,
      "CALL kp.policies()",
    );
    this.assertCypherSuccess(resp, "Failed to load knowledge policy policies");

    const rows = this.parseCypherRows<Record<string, unknown>>(resp);
    const promotion_profiles: PromotionProfileDef[] = [];
    const promotion_policies: PromotionPolicyDef[] = [];

    for (const row of rows) {
      const kind = asString(row.kind);
      if (kind === "profile") {
        promotion_profiles.push({
          Name: asString(row.Name),
          Scope: asString(row.Scope),
          Multiplier: asNumber(row.Multiplier),
          ScoreFloor: asNumber(row.ScoreFloor),
          ScoreCap: asNumber(row.ScoreCap),
          Enabled: asBoolean(row.Enabled),
        });
        continue;
      }
      if (kind === "policy") {
        promotion_policies.push({
          Name: asString(row.Name),
          TargetLabels: asStringArray(row.TargetLabels),
          TargetEdgeType: asOptionalString(row.TargetEdgeType),
          IsWildcard: asBoolean(row.IsWildcard),
          IsEdge: asBoolean(row.IsEdge),
          Enabled: asBoolean(row.Enabled),
          Apply: asString(row.Apply),
        });
      }
    }

    return {
      promotion_profiles,
      promotion_policies,
    };
  }

  async alterKnowledgePolicy(
    statement: string,
    database?: string,
  ): Promise<void> {
    const dbName = await this.getResolvedDatabaseName(database);
    const response = await this.executeCypherOnDatabase(dbName, statement);
    this.assertCypherSuccess(response, "Failed to update knowledge policy");
  }

  async resolveKnowledgePolicy(params: {
    entityId?: string;
    labels?: string[];
    edgeType?: string;
    database?: string;
  }): Promise<ScoringResolution> {
    const dbName = await this.getResolvedDatabaseName(params.database);
    const statement = `CALL kp.resolve('${escapeCypherStringLiteral(
      params.entityId ?? "",
    )}', '${escapeCypherStringLiteral((params.labels ?? []).join(","))}', '${escapeCypherStringLiteral(
      params.edgeType ?? "",
    )}')`;
    const resp = await this.executeCypherOnDatabase(dbName, statement);
    this.assertCypherSuccess(resp, "Failed to resolve knowledge policy");

    const row = this.parseCypherRows<Record<string, unknown>>(resp)[0] ?? {};
    return {
      TargetID: asString(row.TargetID),
      TargetScope: asString(row.TargetScope),
      ResolvedDecayProfileID: asString(row.ResolvedDecayProfileID),
      ResolvedScoreFrom: asString(row.ResolvedScoreFrom),
      ResolutionSourceChain: asStringArray(row.ResolutionSourceChain) ?? [],
      AppliedDecayProfileNames:
        asStringArray(row.AppliedDecayProfileNames) ?? [],
      AppliedPromotionPolicyName: asString(row.AppliedPromotionPolicyName),
      AppliedPromotionProfileName: asString(row.AppliedPromotionProfileName),
      EffectiveRate: asNumber(row.EffectiveRate),
      EffectiveThreshold: asNumber(row.EffectiveThreshold),
      EffectiveMultiplier: asNumber(row.EffectiveMultiplier),
      BaseScore: asNumber(row.BaseScore),
      FinalScore: asNumber(row.FinalScore),
      NoDecay: asBoolean(row.NoDecay),
      SuppressionEligible: asBoolean(row.SuppressionEligible),
      Explanation: asString(row.Explanation),
    };
  }

  async getDeindexStatus(database?: string): Promise<KPDeindexStatusResponse> {
    const dbName = await this.getResolvedDatabaseName(database);
    const resp = await this.executeCypherOnDatabase(
      dbName,
      "CALL kp.deindexStatus()",
    );
    this.assertCypherSuccess(resp, "Failed to load deindex status");

    const rows = this.parseCypherRows<Record<string, unknown>>(resp);
    const first = rows[0] ?? {};
    const items = rows
      .filter((row) => asString(row.workItemId) !== "")
      .map((row) => ({
        workItemId: asString(row.workItemId),
        targetId: asString(row.targetId),
        targetScope: asString(row.targetScope),
        enqueuedAt: asNumber(row.enqueuedAt),
        status: asString(row.status),
      }));

    return {
      pending_count: asNumber(first.pending_count),
      items,
      supported: first.supported !== false,
      message: asOptionalString(first.message),
    };
  }
}

export const api = new NornicDBClient();
