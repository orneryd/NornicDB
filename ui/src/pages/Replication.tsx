import { useEffect, useState, type FormEvent } from "react";
import { Link } from "react-router-dom";
import { RefreshCw } from "lucide-react";
import { Button } from "../components/common/Button";
import { PageHeader } from "../components/common/PageHeader";
import { PageLayout } from "../components/common/PageLayout";
import { api, type ReplicationStatus } from "../utils/api";

const modes = {
  standalone: "Standalone",
  ha_standby: "Primary and standby",
  raft: "Raft",
  multi_region: "Multi-region",
};

const panel = "space-y-3 rounded-xl border border-norse-rune bg-norse-shadow p-4 sm:p-5";

function FenceObservation({ peer }: { peer: string }) {
  const [open, setOpen] = useState(false);
  const [saving, setSaving] = useState(false);
  const [feedback, setFeedback] = useState("");
  const [error, setError] = useState("");
  const [confirmed, setConfirmed] = useState(false);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const fields = new FormData(event.currentTarget);
    const resource = String(fields.get("resource") ?? "").trim();
    const reference = String(fields.get("reference") ?? "").trim();
    setError("");
    if (!resource || !reference) {
      setError("Enter the infrastructure resource ID and evidence reference.");
      return;
    }
    setSaving(true);
    try {
      const receipt = await api.recordFenceObservation({ peer, resource, reference, powered_off: confirmed });
      setFeedback(`Observation recorded at ${new Date(receipt.recorded_at).toLocaleString()}. Promotion is still blocked.`);
      setConfirmed(false);
      setOpen(false);
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : "Check the audit log before submitting again.");
    } finally {
      setSaving(false);
    }
  }

  return (
    <div className="space-y-3">
      <p role="status">{feedback}</p>
      {!open ? (
        <Button variant="secondary" onClick={() => { setFeedback(""); setOpen(true); }}>
          Record power-off observation
        </Button>
      ) : (
        <form onSubmit={submit} className="max-w-xl space-y-3">
          <p>Check <strong className="break-all">{peer}</strong> in your infrastructure console. Keep the old primary powered off during recovery.</p>
          <fieldset disabled={saving} className="space-y-3">
            <label className="block">
              Infrastructure resource ID
              <input name="resource" required maxLength={256} className="mt-1 block w-full rounded border border-norse-rune bg-norse-night p-2 text-white" />
            </label>
            <label className="block">
              Shutdown event or incident reference
              <input name="reference" required maxLength={256} className="mt-1 block w-full rounded border border-norse-rune bg-norse-night p-2 text-white" />
            </label>
            <label className="flex items-start gap-2">
              <input className="mt-1" type="checkbox" required checked={confirmed} onChange={(event) => setConfirmed(event.currentTarget.checked)} />
              I verified that this machine is powered off in the infrastructure control plane.
            </label>
          </fieldset>
          {error && <p role="alert" className="text-red-300">{error}</p>}
          <div className="flex flex-wrap gap-3">
            <Button variant="secondary" disabled={saving} onClick={() => { setOpen(false); setConfirmed(false); setError(""); }}>Cancel</Button>
            <Button type="submit" disabled={saving || !confirmed}>{saving ? "Recording…" : "Save observation to audit log"}</Button>
          </div>
        </form>
      )}
    </div>
  );
}

export function Replication() {
  const [status, setStatus] = useState<ReplicationStatus | null>(null);
  const [error, setError] = useState("");
  const [attempt, setAttempt] = useState(0);
  const [refreshing, setRefreshing] = useState(true);

  useEffect(() => {
    const request = new AbortController();
    const signal = AbortSignal.any([request.signal, AbortSignal.timeout(10000)]);
    setRefreshing(true);
    api.getReplicationStatus(signal).then((result) => {
      if (request.signal.aborted) return;
      setStatus(result);
      setError("");
    }).catch((cause) => {
      if (request.signal.aborted) return;
      setStatus(null);
      setError(signal.aborted ? "Status refresh timed out. Try again." : cause.message);
    }).finally(() => {
      if (!request.signal.aborted) setRefreshing(false);
    });
    return () => request.abort();
  }, [attempt]);

  const peers = status?.peers ?? [];
  const ack = status?.ack_mode === "quorum" ? "Durable standby acknowledgement" :
    status?.ack_mode === "async" ? "Primary-only acknowledgement" : "Unknown";

  return (
    <PageLayout>
      <PageHeader title="Replication" actions={
        <Button variant="secondary" icon={RefreshCw} disabled={refreshing} onClick={() => setAttempt((value) => value + 1)}>
          {refreshing ? "Refreshing…" : "Refresh status"}
        </Button>
      } />
      <div className="mx-auto max-w-5xl space-y-5 p-4 text-norse-silver sm:p-6">
        {error && <p role="alert" className={panel}>{error}</p>}
        {!status && refreshing && <p role="status">Loading replication status…</p>}
        {status && (
          <>
            <section className={panel} aria-labelledby="replication-overview">
              <div className="flex flex-wrap items-baseline justify-between gap-2">
                <h2 id="replication-overview" className="text-lg font-semibold text-white">{modes[status.mode] ?? status.mode}</h2>
                <p role="status" className="text-sm">Status as of {new Date(status.sampled_at).toLocaleString()}</p>
              </div>
              <dl className="grid gap-3 break-words sm:grid-cols-3">
                <div><dt>Local node</dt><dd className="font-medium text-white">{status.node_id || "This server"}</dd></div>
                <div><dt>Role</dt><dd className="font-medium capitalize text-white">{status.role}</dd></div>
                <div><dt>Local replication service</dt><dd className="font-medium text-white">{status.state.replace(/_/g, " ")}</dd></div>
                {status.leader_id && <div><dt>Reported leader</dt><dd className="text-white">{status.leader_id}</dd></div>}
                {status.region && <div><dt>Local region</dt><dd className="text-white">{status.region}</dd></div>}
              </dl>
              {status.mode === "standalone" && <p>This server stores one copy. Configure replication at startup to add another node.</p>}
            </section>

            {status.mode !== "standalone" && (
              <section className={panel} aria-labelledby="replication-peers">
                <h2 id="replication-peers" className="text-lg font-semibold text-white">
                  {status.mode === "multi_region" ? "Reported remote regions" : "Reported peers"}
                </h2>
                {peers.length ? (
                  <ul className="divide-y divide-norse-rune">
                    {peers.map((peer) => (
                      <li key={peer.id} className="flex flex-wrap justify-between gap-2 py-2">
                        <span className="break-all text-white">{peer.id === "peer" ? peer.address : peer.id}</span>
                        <span>{peer.healthy ? "Contact reported" : "No contact reported"}</span>
                      </li>
                    ))}
                  </ul>
                ) : <p>The local server reported no peers in this view.</p>}
                <Link className="text-nornic-primary underline" to="/operations/health?subsystem=replication">Open health metrics</Link>
              </section>
            )}

            {status.mode === "ha_standby" && (
              <>
                <section className={panel} aria-labelledby="replication-ack">
                  <h2 id="replication-ack" className="text-lg font-semibold text-white">Write acknowledgement</h2>
                  <p><strong className="text-white">{ack}</strong> {status.ack_mode && <code>({status.ack_mode})</code>}</p>
                  {status.ack_mode === "quorum" && <p>The primary waits for the standby to sync. An unreachable standby prevents quorum acknowledgements.</p>}
                  {status.ack_mode === "async" && <p>The primary can acknowledge while the standby is offline. Recent writes may still be absent from the standby.</p>}
                  <p>Set this policy at startup with <code className="break-all">NORNICDB_CLUSTER_HA_SYNC_MODE</code>.</p>
                </section>
                {status.role === "standby" && (
                  <section className={panel} aria-labelledby="replication-promotion">
                    <h2 id="replication-promotion" className="text-lg font-semibold text-white">Promotion blocked</h2>
                    <p>Promotion requires proof of the old primary’s loss of write authority and a verified copy of its data and schema.</p>
                    {status.can_record_fence && peers[0]?.address ? (
                      <FenceObservation key={peers[0].address} peer={peers[0].address} />
                    ) : <p>Recording requires an authenticated administrator, a ready standby, and a file-backed audit log.</p>}
                  </section>
                )}
              </>
            )}

            {(status.mode === "raft" || status.mode === "multi_region") && (
              <section className={panel} aria-labelledby="replication-election">
                <h2 id="replication-election" className="text-lg font-semibold text-white">
                  {status.mode === "multi_region" ? "Local leader election" : "Leader election"}
                </h2>
                {Boolean(status.voter_count && status.votes_needed) && (
                  <p><strong className="text-white">{status.votes_needed} of {status.voter_count} configured local voters</strong> are required for a majority.</p>
                )}
                <p>A majority of data-bearing Raft voters elects the leader. With three voters, two survivors can keep forming a majority.</p>
                {status.mode === "multi_region" && <p>Local elections and remote replication are distinct. This view reports remote contact from the current region.</p>}
              </section>
            )}
          </>
        )}
      </div>
    </PageLayout>
  );
}
