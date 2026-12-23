"use client";

import { useCallback, useEffect, useMemo, useState } from "react";

type Incident = {
  incident_id: string;
  pipeline_id: string;
  dag_id: string;
  failure_type: string;
  final_status: string;
  approval_status: string;
};

const statusStyle = (status: string) => {
  if (status === "AWAITING_APPROVAL" || status === "PENDING_APPROVAL")
    return "border-amber-500/30 bg-amber-500/10 text-amber-300";
  if (status === "REMEDIATED_IN_SANDBOX" || status === "APPROVED")
    return "border-emerald-500/30 bg-emerald-500/10 text-emerald-300";
  if (status === "REMEDIATION_REJECTED" || status === "REJECTED")
    return "border-red-500/30 bg-red-500/10 text-red-300";
  if (status === "REMEDIATION_ESCALATED" || status === "APPROVED_MANUAL_ONLY")
    return "border-orange-500/30 bg-orange-500/10 text-orange-300";
  return "border-slate-500/30 bg-slate-500/10 text-slate-300";
};

function StatusBadge({ status }: { status: string }) {
  return (
    <span className={`inline-flex whitespace-nowrap rounded-full border px-2.5 py-1 text-xs font-medium ${statusStyle(status)}`}>
      {status.replaceAll("_", " ")}
    </span>
  );
}

export default function Home() {
  const [incidents, setIncidents] = useState<Incident[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [search, setSearch] = useState("");
  const [filter, setFilter] = useState("ALL");
  const [lastUpdated, setLastUpdated] = useState("");

  const loadIncidents = useCallback(async () => {
    try {
      const response = await fetch("/api/incidents", { cache: "no-store" });
      if (!response.ok) throw new Error("Could not retrieve incidents");
      const data = await response.json();
      if (!Array.isArray(data)) throw new Error("Unexpected API response");
      setIncidents(data);
      setError("");
      setLastUpdated(new Date().toLocaleTimeString());
    } catch {
      setError("Unable to connect to the DataOps API. Check that FastAPI is running.");
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    loadIncidents();
    const timer = setInterval(loadIncidents, 15000);
    return () => clearInterval(timer);
  }, [loadIncidents]);

  const counts = useMemo(() => ({
    total: incidents.length,
    pending: incidents.filter(i => i.approval_status === "PENDING_APPROVAL").length,
    remediated: incidents.filter(i => i.final_status === "REMEDIATED_IN_SANDBOX").length,
    rejected: incidents.filter(i => i.final_status === "REMEDIATION_REJECTED").length,
    escalated: incidents.filter(i => i.final_status === "REMEDIATION_ESCALATED").length,
  }), [incidents]);

  const filtered = useMemo(() => incidents.filter(i => {
    const term = search.toLowerCase();
    const matchesSearch = [i.incident_id, i.pipeline_id, i.dag_id, i.failure_type]
      .some(value => value.toLowerCase().includes(term));
    const matchesFilter =
      filter === "ALL" ||
      (filter === "PENDING" && i.approval_status === "PENDING_APPROVAL") ||
      (filter === "REMEDIATED" && i.final_status === "REMEDIATED_IN_SANDBOX") ||
      (filter === "REJECTED" && i.final_status === "REMEDIATION_REJECTED") ||
      (filter === "ESCALATED" && i.final_status === "REMEDIATION_ESCALATED");
    return matchesSearch && matchesFilter;
  }), [incidents, search, filter]);

  const cards = [
    { label: "Total incidents", value: counts.total, note: "All recorded incidents", color: "text-white", dot: "bg-sky-400" },
    { label: "Awaiting approval", value: counts.pending, note: "Human review required", color: "text-amber-300", dot: "bg-amber-400" },
    { label: "Remediated", value: counts.remediated, note: "Completed in sandbox", color: "text-emerald-300", dot: "bg-emerald-400" },
    { label: "Rejected", value: counts.rejected, note: "Remediation rejected", color: "text-red-300", dot: "bg-red-400" },
    { label: "Escalated", value: counts.escalated, note: "Manual intervention", color: "text-orange-300", dot: "bg-orange-400" },
  ];

  return (
    <main className="min-h-screen bg-[#080d18] text-slate-100">
      <aside className="fixed inset-y-0 left-0 z-10 hidden w-64 border-r border-white/10 bg-[#0b1220] px-5 py-7 lg:block">
        <div className="flex items-center gap-3">
          <div className="flex h-10 w-10 items-center justify-center rounded-xl bg-sky-500/15 text-xl text-sky-300">⌘</div>
          <div>
            <p className="font-semibold tracking-wide">DATAOPS AI</p>
            <p className="text-xs text-slate-500">Reliability platform</p>
          </div>
        </div>
        <div className="mt-12">
          <p className="mb-3 px-3 text-xs font-semibold uppercase tracking-widest text-slate-600">Workspace</p>
          <div className="rounded-lg border border-sky-400/20 bg-sky-400/10 px-3 py-3 text-sm font-medium text-sky-300">
            <span className="mr-3">▦</span> Incident overview
          </div>
        </div>
        <div className="absolute bottom-7 left-5 right-5 border-t border-white/10 pt-5">
          <div className="flex items-center gap-2 text-xs text-emerald-400">
            <span className="h-2 w-2 rounded-full bg-emerald-400" />
            Dashboard active
          </div>
          <p className="mt-2 text-xs text-slate-600">FastAPI · LangGraph · PostgreSQL</p>
        </div>
      </aside>

      <section className="lg:ml-64">
        <header className="flex flex-wrap items-center justify-between gap-4 border-b border-white/10 bg-[#0b1220]/80 px-6 py-5 md:px-9">
          <div>
            <p className="text-xs font-medium uppercase tracking-[0.2em] text-sky-400">Operations center</p>
            <h1 className="mt-1 text-2xl font-semibold tracking-tight">Incident overview</h1>
            <p className="mt-1 text-sm text-slate-500">Monitor pipeline reliability and remediation workflows.</p>
          </div>
          <div className="flex items-center gap-3">
            <span className="hidden text-xs text-slate-500 sm:inline">Auto-refresh · 15 sec</span>
            <button onClick={loadIncidents} className="rounded-lg border border-white/10 bg-white/5 px-4 py-2 text-sm transition hover:bg-white/10">
              ↻ Refresh
            </button>
          </div>
        </header>

        <div className="space-y-7 px-6 py-7 md:px-9">
          {error && (
            <div className="rounded-xl border border-red-500/30 bg-red-500/10 px-4 py-3 text-sm text-red-300">{error}</div>
          )}

          <div className="flex flex-wrap items-center justify-between gap-2">
            <div>
              <h2 className="font-semibold">System snapshot</h2>
              <p className="mt-1 text-xs text-slate-500">Live figures from the incident API</p>
            </div>
            <p className="text-xs text-slate-500">
              {lastUpdated ? `Last updated ${lastUpdated}` : "Waiting for API data"}
            </p>
          </div>

          <div className="grid gap-4 sm:grid-cols-2 xl:grid-cols-5">
            {cards.map(card => (
              <div key={card.label} className="rounded-xl border border-white/10 bg-[#111b2b] p-5 shadow-lg shadow-black/10">
                <div className="flex items-center justify-between">
                  <p className="text-sm text-slate-400">{card.label}</p>
                  <span className={`h-2 w-2 rounded-full ${card.dot}`} />
                </div>
                <p className={`mt-4 text-3xl font-semibold tracking-tight ${card.color}`}>
                  {loading ? "—" : card.value}
                </p>
                <p className="mt-2 text-xs text-slate-500">{card.note}</p>
              </div>
            ))}
          </div>

          <div className="rounded-xl border border-white/10 bg-[#111b2b]">
            <div className="flex flex-wrap items-center justify-between gap-3 border-b border-white/10 px-5 py-5">
              <div>
                <h2 className="font-semibold">Incident registry</h2>
                <p className="mt-1 text-xs text-slate-500">{filtered.length} records displayed</p>
              </div>
              <div className="flex w-full flex-wrap gap-2 sm:w-auto">
                <input
                  value={search}
                  onChange={e => setSearch(e.target.value)}
                  placeholder="Search incidents..."
                  className="min-w-0 flex-1 rounded-lg border border-white/10 bg-[#080d18] px-3 py-2 text-sm outline-none placeholder:text-slate-600 focus:border-sky-500 sm:w-52"
                />
                <select
                  value={filter}
                  onChange={e => setFilter(e.target.value)}
                  className="rounded-lg border border-white/10 bg-[#080d18] px-3 py-2 text-sm text-slate-300 outline-none focus:border-sky-500"
                >
                  <option value="ALL">All statuses</option>
                  <option value="PENDING">Awaiting approval</option>
                  <option value="REMEDIATED">Remediated</option>
                  <option value="REJECTED">Rejected</option>
                  <option value="ESCALATED">Escalated</option>
                </select>
              </div>
            </div>

            <div className="overflow-x-auto">
              <table className="w-full min-w-[850px] text-left text-sm">
                <thead className="bg-white/[0.025] text-xs uppercase tracking-wider text-slate-500">
                  <tr>
                    <th className="px-5 py-4 font-medium">Incident ID</th>
                    <th className="px-5 py-4 font-medium">Pipeline</th>
                    <th className="px-5 py-4 font-medium">Failure type</th>
                    <th className="px-5 py-4 font-medium">Final status</th>
                    <th className="px-5 py-4 font-medium">Approval</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-white/[0.06]">
                  {loading && incidents.length === 0 ? (
                    <tr><td colSpan={5} className="px-5 py-12 text-center text-slate-500">Loading incidents...</td></tr>
                  ) : filtered.length === 0 ? (
                    <tr><td colSpan={5} className="px-5 py-12 text-center text-slate-500">No matching incidents found.</td></tr>
                  ) : filtered.map(incident => (
                    <tr key={incident.incident_id} className="transition hover:bg-white/[0.025]">
                      <td className="whitespace-nowrap px-5 py-4 font-mono text-xs text-sky-300">{incident.incident_id}</td>
                      <td className="px-5 py-4 text-slate-300">{incident.pipeline_id}</td>
                      <td className="px-5 py-4 text-slate-400">{incident.failure_type.replaceAll("_", " ")}</td>
                      <td className="px-5 py-4"><StatusBadge status={incident.final_status} /></td>
                      <td className="px-5 py-4"><StatusBadge status={incident.approval_status} /></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <div className="border-t border-white/10 px-5 py-3 text-xs text-slate-600">
              Incident data is served by the DataOps AI FastAPI backend.
            </div>
          </div>

          <footer className="flex flex-wrap justify-between gap-2 pb-5 text-xs text-slate-600">
            <span>DataOps AI · Autonomous Data Infrastructure Reliability & Governance</span>
            <span>Monitoring via Prometheus & Grafana</span>
          </footer>
        </div>
      </section>
    </main>
  );
}
