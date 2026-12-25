/**
 * Deterministic synthetic workload: a small fleet of services exposing request
 * counters, a latency histogram and CPU gauges. One instance has a scheduled
 * "incident" window with elevated errors and latency so the default alert
 * rules have something to catch.
 */

export interface WorkloadSample {
  labels: Record<string, string>;
  t: number;
  v: number;
}

const SERVICES = ['checkout', 'catalog', 'auth'] as const;
const INSTANCES = 3;
const BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5];

/** Small seeded PRNG (mulberry32) so runs are reproducible. */
function rng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

interface InstanceState {
  service: string;
  instance: string;
  requests: Record<string, number>;
  buckets: number[];
  sum: number;
  count: number;
}

export class Workload {
  private readonly rand: () => number;
  private readonly state: InstanceState[] = [];

  constructor(
    seed = 42,
    /** Incident: every `incidentEveryMs`, `incidentLengthMs` of trouble on checkout-0. */
    private readonly incidentEveryMs = 20 * 60_000,
    private readonly incidentLengthMs = 6 * 60_000,
  ) {
    this.rand = rng(seed);
    for (const service of SERVICES) {
      for (let i = 0; i < INSTANCES; i++) {
        this.state.push({
          service,
          instance: `${service}-${i}`,
          requests: { '200': 0, '404': 0, '500': 0 },
          buckets: BUCKETS.map(() => 0),
          sum: 0,
          count: 0,
        });
      }
    }
  }

  inIncident(t: number): boolean {
    return t % this.incidentEveryMs < this.incidentLengthMs;
  }

  /** Advances the simulation by `dtMs` ending at `t` and returns one scrape worth of samples. */
  tick(t: number, dtMs: number): WorkloadSample[] {
    const out: WorkloadSample[] = [];
    const hour = (t / 3_600_000) % 24;
    const diurnal = 0.6 + 0.4 * Math.sin((hour / 24) * 2 * Math.PI);
    for (const s of this.state) {
      const base = s.service === 'catalog' ? 120 : s.service === 'checkout' ? 40 : 70;
      const incident = s.instance === 'checkout-0' && this.inIncident(t);
      const rps = base * diurnal * (0.85 + 0.3 * this.rand());
      const n = Math.round((rps * dtMs) / 1000);
      const errRate = incident ? 0.25 : 0.004;
      const errors = Math.round(n * errRate * (0.5 + this.rand()));
      const notFound = Math.round(n * 0.02);
      s.requests['500']! += errors;
      s.requests['404']! += notFound;
      s.requests['200']! += Math.max(0, n - errors - notFound);
      const median = incident ? 0.6 : s.service === 'auth' ? 0.02 : 0.045;
      for (let i = 0; i < n; i++) {
        // log-normal-ish latency
        const lat = median * Math.exp((this.rand() - 0.5) * 1.6 + (this.rand() < 0.02 ? 1.5 : 0));
        s.sum += lat;
        s.count++;
        for (let b = 0; b < BUCKETS.length; b++) if (lat <= BUCKETS[b]!) s.buckets[b]!++;
      }
      const common = { job: 'demo', service: s.service, instance: s.instance };
      for (const [code, v] of Object.entries(s.requests)) {
        out.push({ labels: { __name__: 'http_requests_total', ...common, code }, t, v });
      }
      BUCKETS.forEach((le, b) => {
        out.push({
          labels: { __name__: 'http_request_duration_seconds_bucket', ...common, le: String(le) },
          t,
          v: s.buckets[b]!,
        });
      });
      out.push({
        labels: { __name__: 'http_request_duration_seconds_bucket', ...common, le: '+Inf' },
        t,
        v: s.count,
      });
      out.push({ labels: { __name__: 'http_request_duration_seconds_sum', ...common }, t, v: s.sum });
      out.push({ labels: { __name__: 'http_request_duration_seconds_count', ...common }, t, v: s.count });
      const cpu = Math.min(
        1,
        0.15 + 0.5 * diurnal * (base / 120) + (incident ? 0.35 : 0) + 0.05 * this.rand(),
      );
      out.push({ labels: { __name__: 'process_cpu_utilization', ...common }, t, v: Number(cpu.toFixed(4)) });
      out.push({ labels: { __name__: 'up', ...common }, t, v: 1 });
    }
    return out;
  }
}
