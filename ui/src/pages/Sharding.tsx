import { useEffect, useState } from "react";
import { Link } from "react-router-dom";
import { RefreshCw } from "lucide-react";
import { Button } from "../components/common/Button";
import { PageHeader } from "../components/common/PageHeader";
import { PageLayout } from "../components/common/PageLayout";
import { api, type DatabaseInfo } from "../utils/api";
import { quoteIdentifier } from "../utils/schemaOperations";
import { useViewState } from "../utils/useUrlState";

const accessLabels: Record<string, string> = {
  read: "Read only",
  write: "Write only",
  read_write: "Read and write",
};

export function Sharding() {
  const [selection, setSelection] = useViewState("composite", "");
  const [names, setNames] = useState<string[] | null>(null);
  const [detail, setDetail] = useState<DatabaseInfo | null>(null);
  const [updatedAt, setUpdatedAt] = useState<Date | null>(null);
  const [catalogError, setCatalogError] = useState("");
  const [detailError, setDetailError] = useState("");
  const [refresh, setRefresh] = useState(0);
  const selected = names?.includes(selection) ? selection : names?.[0];

  useEffect(() => {
    let active = true;
    setCatalogError("");
    setNames(null);
    api.listCompositeDatabases().then((result) => {
      if (active) setNames(result);
    }).catch(() => {
      if (active) setCatalogError("Could not load the database catalog. Refresh to try again.");
    });
    return () => { active = false; };
  }, [refresh]);

  useEffect(() => {
    setDetail(null);
    setDetailError("");
    setUpdatedAt(null);
    if (!selected) return;
    const request = new AbortController();
    api.getDatabaseInfo(selected, AbortSignal.any([request.signal, AbortSignal.timeout(15000)])).then((result) => {
      if (request.signal.aborted) return;
      setDetail(result);
      setUpdatedAt(new Date());
    }).catch(() => {
      if (!request.signal.aborted) setDetailError("Could not load this composite. Check your access and refresh.");
    });
    return () => request.abort();
  }, [selected, refresh]);

  const current = detail?.name === selected ? detail : null;
  const stats = new Map(current?.statsProvenance?.map((row) => [row.alias, row]));
  return (
    <PageLayout>
      <PageHeader title="Sharding" actions={
        <Button variant="secondary" icon={RefreshCw} onClick={() => setRefresh((value) => value + 1)}>Refresh topology</Button>
      } />
      <div className="mx-auto max-w-5xl space-y-5 p-4 text-norse-silver sm:p-6">
        <p>A composite database routes queries to local and remote databases through named constituents. Applications select the destination with <code>USE</code>.</p>
        {catalogError && <p role="alert">{catalogError}</p>}
        {!names && !catalogError && <p role="status">Loading composite databases…</p>}
        {names?.length === 0 && (
          <div className="rounded-xl border border-norse-rune bg-norse-shadow p-5">
            <h2 className="font-semibold text-white">No composite databases are visible</h2>
            <p className="mt-2">Open Databases to review the catalog you can access.</p>
            <Link className="mt-2 inline-block text-nornic-primary underline" to="/databases">Open Databases</Link>
          </div>
        )}
        {selected && (
          <>
            <section className="flex flex-wrap items-end justify-between gap-3" aria-label="Composite database selection">
              <label className="block">
                Composite database
                <select value={selected} onChange={(event) => setSelection(event.currentTarget.value)}
                  className="mt-1 block max-w-full rounded border border-norse-rune bg-norse-shadow p-2 text-white">
                  {names?.map((name) => <option key={name} value={name}>{name}</option>)}
                </select>
              </label>
              <Link className="text-nornic-primary underline" to={`/databases/${encodeURIComponent(selected)}`}>Open database details</Link>
            </section>
            {detailError && <p role="alert">{detailError}</p>}
            {!current && !detailError && <p role="status">Loading constituents…</p>}
            {current && (
              <section className="space-y-4 rounded-xl border border-norse-rune bg-norse-shadow p-4 sm:p-5" aria-labelledby="shard-topology">
                <div className="flex flex-wrap items-baseline justify-between gap-2">
                  <h2 id="shard-topology" className="text-lg font-semibold text-white">Constituents</h2>
                  {updatedAt && <p role="status" className="text-sm">Sample received at {updatedAt.toLocaleString()}</p>}
                </div>
                {current.statsPartial && <p role="status">Some probes were unavailable. Counts are shown only for constituents that reported them.</p>}
                {current.constituents?.length ? (
                  <ul className="grid grid-cols-1 gap-3 md:grid-cols-2">
                    {current.constituents.map((entry) => {
                      const sample = stats.get(entry.alias);
                      return (
                        <li key={entry.alias} className="min-w-0 space-y-2 rounded-lg border border-norse-rune bg-norse-night p-3">
                          <h3 className="break-all font-semibold text-white">{entry.alias}</h3>
                          <p className="break-all"><code>USE {quoteIdentifier(current.name)}.{quoteIdentifier(entry.alias)}</code></p>
                          <dl className="grid grid-cols-2 gap-2">
                            <div><dt>Placement</dt><dd className="capitalize text-white">{entry.type}</dd></div>
                            <div><dt>Access</dt><dd className="text-white">{accessLabels[entry.accessMode] ?? entry.accessMode}</dd></div>
                            <div className="col-span-2 break-all"><dt>Target database</dt><dd className="text-white">{entry.databaseName}</dd>{entry.uri && <dd>{entry.uri}</dd>}</div>
                            <div className="col-span-2"><dt>Data probe</dt><dd className="text-white">{sample ? sample.reachable ? "Available" : "Unavailable" : "No sample"}</dd></div>
                            {sample?.reachable && (
                              <>
                                <div><dt>Nodes</dt><dd className="text-white">{sample.nodeCount.toLocaleString()}</dd></div>
                                <div><dt>Relationships</dt><dd className="text-white">{sample.edgeCount.toLocaleString()}</dd></div>
                              </>
                            )}
                          </dl>
                        </li>
                      );
                    })}
                  </ul>
                ) : <p>This composite has no constituent destinations.</p>}
              </section>
            )}
          </>
        )}
      </div>
    </PageLayout>
  );
}
