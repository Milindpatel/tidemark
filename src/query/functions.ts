/**
 * Range-vector kernels. Each operates on a window [lo, hi) of a series'
 * parallel timestamp/value arrays, so evaluating a range query never copies
 * samples per step.
 */

export interface Window {
  ts: readonly number[];
  vs: readonly number[];
  lo: number;
  hi: number;
}

/**
 * Prometheus-compatible extrapolated rate/increase/delta.
 *
 * The raw difference between the first and last sample in the window is
 * extrapolated towards the window edges (but no further than half an average
 * sample interval beyond the data, and never below zero for counters), and
 * counter resets are compensated by adding back the value before each drop.
 */
export function extrapolatedRate(
  w: Window,
  rangeStartMs: number,
  rangeEndMs: number,
  isCounter: boolean,
  isRate: boolean,
): number | null {
  const n = w.hi - w.lo;
  if (n < 2) return null;
  const firstT = w.ts[w.lo]!;
  const lastT = w.ts[w.hi - 1]!;
  const firstV = w.vs[w.lo]!;
  const lastV = w.vs[w.hi - 1]!;
  let result = lastV - firstV;
  if (isCounter) {
    for (let i = w.lo + 1; i < w.hi; i++) {
      const prev = w.vs[i - 1]!;
      if (w.vs[i]! < prev) result += prev;
    }
  }
  const sampledInterval = (lastT - firstT) / 1000;
  if (sampledInterval <= 0) return null;
  const avgInterval = sampledInterval / (n - 1);
  let durationToStart = (firstT - rangeStartMs) / 1000;
  const durationToEnd = (rangeEndMs - lastT) / 1000;
  if (isCounter && result > 0 && firstV >= 0) {
    const durationToZero = sampledInterval * (firstV / result);
    if (durationToZero < durationToStart) durationToStart = durationToZero;
  }
  const threshold = avgInterval * 1.1;
  let extrapolateTo = sampledInterval;
  extrapolateTo += durationToStart < threshold ? durationToStart : avgInterval / 2;
  extrapolateTo += durationToEnd < threshold ? durationToEnd : avgInterval / 2;
  result *= extrapolateTo / sampledInterval;
  if (isRate) result /= (rangeEndMs - rangeStartMs) / 1000;
  return result;
}

export function instantRate(w: Window): number | null {
  if (w.hi - w.lo < 2) return null;
  const t1 = w.ts[w.hi - 2]!;
  const t2 = w.ts[w.hi - 1]!;
  const v1 = w.vs[w.hi - 2]!;
  const v2 = w.vs[w.hi - 1]!;
  const diff = v2 < v1 ? v2 : v2 - v1; // counter reset: the new value is the increase
  const dt = (t2 - t1) / 1000;
  return dt > 0 ? diff / dt : null;
}

export function overTime(func: string, w: Window): number | null {
  const n = w.hi - w.lo;
  if (n === 0) return null;
  switch (func) {
    case 'count_over_time':
      return n;
    case 'last_over_time':
      return w.vs[w.hi - 1]!;
  }
  let sum = 0;
  let min = Infinity;
  let max = -Infinity;
  for (let i = w.lo; i < w.hi; i++) {
    const v = w.vs[i]!;
    sum += v;
    if (v < min || Number.isNaN(min)) min = v;
    if (v > max || Number.isNaN(max)) max = v;
  }
  switch (func) {
    case 'sum_over_time':
      return sum;
    case 'avg_over_time':
      return sum / n;
    case 'min_over_time':
      return min;
    case 'max_over_time':
      return max;
    case 'stddev_over_time': {
      const mean = sum / n;
      let sq = 0;
      for (let i = w.lo; i < w.hi; i++) sq += (w.vs[i]! - mean) ** 2;
      return Math.sqrt(sq / n);
    }
  }
  throw new Error(`unknown over_time function ${func}`);
}

export interface Bucket {
  upper: number;
  count: number;
}

/**
 * histogram_quantile over classic cumulative buckets (`le` label), with linear
 * interpolation inside the bucket that contains the requested rank.
 */
export function bucketQuantile(q: number, input: Bucket[]): number {
  if (Number.isNaN(q)) return NaN;
  if (q < 0) return -Infinity;
  if (q > 1) return Infinity;
  const buckets = [...input].sort((a, b) => a.upper - b.upper);
  if (buckets.length < 2) return NaN;
  if (buckets[buckets.length - 1]!.upper !== Infinity) return NaN;
  // Enforce monotonic counts (rate() of separately-scraped buckets can jitter).
  for (let i = 1; i < buckets.length; i++) {
    if (buckets[i]!.count < buckets[i - 1]!.count)
      buckets[i] = { ...buckets[i]!, count: buckets[i - 1]!.count };
  }
  const total = buckets[buckets.length - 1]!.count;
  if (total === 0) return NaN;
  let rank = q * total;
  let b = buckets.findIndex((x) => x.count >= rank);
  if (b < 0) b = buckets.length - 1;
  if (b === buckets.length - 1) return buckets[buckets.length - 2]!.upper;
  if (b === 0 && buckets[0]!.upper <= 0) return buckets[0]!.upper;
  let start = 0;
  const end = buckets[b]!.upper;
  let count = buckets[b]!.count;
  if (b > 0) {
    start = buckets[b - 1]!.upper;
    count -= buckets[b - 1]!.count;
    rank -= buckets[b - 1]!.count;
  }
  if (count === 0) return start;
  return start + (end - start) * (rank / count);
}

export function quantile(q: number, values: number[]): number {
  if (values.length === 0) return NaN;
  if (q < 0) return -Infinity;
  if (q > 1) return Infinity;
  const sorted = [...values].sort((a, b) => a - b);
  const rank = q * (sorted.length - 1);
  const lo = Math.max(0, Math.floor(rank));
  const hi = Math.min(sorted.length - 1, lo + 1);
  const weight = rank - Math.floor(rank);
  return sorted[lo]! * (1 - weight) + sorted[hi]! * weight;
}
