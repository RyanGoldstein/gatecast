/**
 * Latency accounting for the load driver.
 *
 * Split out from the driver because this is the part that is easy to get
 * subtly, invisibly wrong — and the part worth unit-testing. A load test that
 * measures the wrong thing does not fail; it reports a comfortable number.
 *
 * ## The mistake this exists to avoid
 *
 * The obvious way to drive load is a pool of N workers, each looping "send,
 * await, send again". That is a CLOSED loop, and it cannot show you saturation:
 * when the server slows down, the workers send LESS, so offered load falls to
 * match whatever the server can manage. The system always looks like it is
 * keeping up, because the load generator quietly backed off.
 *
 * Worse, the latency figure is wrong in the same direction. If a request was
 * supposed to start at t=100ms but a busy worker only got to it at t=900ms, the
 * 800ms of queueing is invisible — the timer starts when the request is finally
 * sent. This is *coordinated omission*: the samples that would have been slow
 * are the ones that never got taken.
 *
 * So this records latency from the time a request was DUE, not the time it was
 * sent. A request due at t=100 that completes at t=1000 is a 900ms sample, even
 * if it was only in flight for 100ms of that. That is what the user experienced.
 *
 * ## Percentiles
 *
 * Kept as a full sorted sample rather than a running average, because the
 * average is the one statistic that cannot show you a problem: a p99 of 4s
 * hides completely behind a mean of 30ms. Memory is bounded by `limit` with
 * reservoir sampling, so a long run does not grow without end.
 */

export interface Sample {
  /** When the request was DUE, in ms on the same clock as `completedAt`. */
  dueAt: number;
  /** When it actually started. Later than `dueAt` means the driver fell behind. */
  startedAt: number;
  completedAt: number;
  ok: boolean;
  /** Grouping label — usually the scenario name. */
  kind: string;
  status?: number;
  bytes?: number;
  error?: string;
}

export interface Stats {
  kind: string;
  count: number;
  errors: number;
  /** Requests the driver could not issue on time, i.e. it was the bottleneck. */
  late: number;
  /** Worst observed lateness, ms. A large value invalidates the run. */
  maxLatenessMs: number;
  bytes: number;
  /** Latency from DUE to complete — what a user would have experienced. */
  service: Percentiles;
  /** Latency from SENT to complete — the server's own view. */
  inFlight: Percentiles;
  throughputPerSec: number;
  bytesPerSec: number;
  /** Seconds the rates are computed over — the MEASURED window, not the run. */
  windowSec: number;
  /** Distinct HTTP statuses seen, by count. */
  statuses: Record<string, number>;
}

export interface Percentiles {
  min: number;
  p50: number;
  p90: number;
  p99: number;
  max: number;
  mean: number;
}

const EMPTY: Percentiles = { min: 0, p50: 0, p90: 0, p99: 0, max: 0, mean: 0 };

/**
 * Nearest-rank percentile over a sorted array.
 *
 * Nearest-rank rather than interpolation: every value reported is a value that
 * actually occurred, which matters when someone asks "which request was that?"
 */
export function percentile(sorted: readonly number[], q: number): number {
  if (sorted.length === 0) return 0;
  const rank = Math.ceil(q * sorted.length);
  return sorted[Math.min(Math.max(rank, 1), sorted.length) - 1] ?? 0;
}

function summarise(values: number[]): Percentiles {
  if (values.length === 0) return EMPTY;
  const sorted = [...values].sort((a, b) => a - b);
  const total = sorted.reduce((sum, v) => sum + v, 0);
  return {
    min: sorted[0] ?? 0,
    p50: percentile(sorted, 0.5),
    p90: percentile(sorted, 0.9),
    p99: percentile(sorted, 0.99),
    max: sorted[sorted.length - 1] ?? 0,
    mean: total / sorted.length,
  };
}

/**
 * Collects samples and reports per-kind statistics.
 *
 * `warmupMs` discards everything before that offset: the first requests pay for
 * connection setup, JIT and an empty cache, and folding them in makes a run look
 * worse the shorter it is.
 */
export class Recorder {
  private readonly samples = new Map<string, Sample[]>();
  private readonly seen = new Map<string, number>();
  private readonly startedAt: number;
  /**
   * When measurement actually began, and the last sample seen.
   *
   * Rates MUST be computed over this window, not over the wall time of the
   * process. The first version divided by (now - construction), which included
   * both the warmup and the post-run drain: a 10-second measured window inside
   * a 14-second process reported 143/s for a run that was cleanly doing 200/s.
   * The run looked 30% short of its target and it was the arithmetic.
   */
  private measuringFrom: number | null = null;
  private lastSampleAt: number | null = null;

  // An explicit field rather than a TypeScript parameter property: Node's
  // native type stripping is strip-ONLY, and a parameter property needs code
  // generated for it. Keeping to strip-only syntax is what lets these tools run
  // with no build step and no extra dependency.
  private readonly options: { warmupMs?: number; limit?: number; now?: () => number };

  constructor(options: { warmupMs?: number; limit?: number; now?: () => number } = {}) {
    this.options = options;
    this.startedAt = (options.now ?? (() => performance.now()))();
  }

  private now(): number {
    return (this.options.now ?? (() => performance.now()))();
  }

  add(sample: Sample): void {
    if (sample.completedAt - this.startedAt < (this.options.warmupMs ?? 0)) return;

    const limit = this.options.limit ?? 100_000;
    const bucket = this.samples.get(sample.kind) ?? [];
    if (bucket.length === 0) this.samples.set(sample.kind, bucket);

    this.measuringFrom ??= sample.completedAt;
    this.lastSampleAt = sample.completedAt;

    const seen = (this.seen.get(sample.kind) ?? 0) + 1;
    this.seen.set(sample.kind, seen);

    if (bucket.length < limit) {
      bucket.push(sample);
      return;
    }
    // Reservoir sampling: every sample keeps an equal chance of being retained,
    // so a long run stays representative instead of becoming a record of its
    // own first few seconds.
    const index = Math.floor(Math.random() * seen);
    if (index < limit) bucket[index] = sample;
  }

  kinds(): string[] {
    return [...this.samples.keys()].sort();
  }

  stats(kind: string): Stats {
    const bucket = this.samples.get(kind) ?? [];
    const elapsedSec = Math.max(
      ((this.lastSampleAt ?? this.startedAt) - (this.measuringFrom ?? this.startedAt)) / 1000,
      0.001,
    );
    const retained = bucket.length;
    const observed = this.seen.get(kind) ?? 0;
    // Rates come from the OBSERVED count, not the retained sample — otherwise
    // the reservoir cap would silently flatten throughput on a long run.
    const scale = retained > 0 ? observed / retained : 0;

    const statuses: Record<string, number> = {};
    let errors = 0;
    let late = 0;
    let maxLateness = 0;
    let bytes = 0;
    const service: number[] = [];
    const inFlight: number[] = [];

    for (const s of bucket) {
      if (!s.ok) errors += 1;
      const lateness = s.startedAt - s.dueAt;
      if (lateness > 1) {
        late += 1;
        if (lateness > maxLateness) maxLateness = lateness;
      }
      bytes += s.bytes ?? 0;
      service.push(s.completedAt - s.dueAt);
      inFlight.push(s.completedAt - s.startedAt);
      const key = s.status === undefined ? (s.error ?? 'error') : String(s.status);
      statuses[key] = (statuses[key] ?? 0) + 1;
    }

    return {
      kind,
      count: observed,
      errors: Math.round(errors * scale),
      late: Math.round(late * scale),
      maxLatenessMs: maxLateness,
      bytes: Math.round(bytes * scale),
      service: summarise(service),
      inFlight: summarise(inFlight),
      throughputPerSec: observed / elapsedSec,
      bytesPerSec: (bytes * scale) / elapsedSec,
      windowSec: elapsedSec,
      statuses,
    };
  }

  all(): Stats[] {
    return this.kinds().map((kind) => this.stats(kind));
  }
}

/** Render one `Stats` as an aligned line for a terminal. */
export function formatStats(stats: Stats): string {
  const ms = (n: number) => `${n.toFixed(1)}ms`;
  const parts = [
    stats.kind.padEnd(14),
    `n=${String(stats.count).padStart(7)}`,
    `err=${String(stats.errors).padStart(5)}`,
    `${stats.throughputPerSec.toFixed(0).padStart(6)}/s`,
    `over ${stats.windowSec.toFixed(1)}s`,
    `${(stats.bytesPerSec / 1024).toFixed(0).padStart(7)} KiB/s`,
    `p50=${ms(stats.service.p50).padStart(9)}`,
    `p90=${ms(stats.service.p90).padStart(9)}`,
    `p99=${ms(stats.service.p99).padStart(9)}`,
    `max=${ms(stats.service.max).padStart(9)}`,
  ];
  return parts.join('  ');
}

/**
 * The health of the RUN, not of the target.
 *
 * A load test whose driver could not keep up is not a measurement of the
 * server — it is a measurement of the driver, and reporting its numbers as if
 * they described the target is how a load test misleads. Say so loudly.
 */
export function describeRunHealth(all: readonly Stats[], intervalMs = 0): string[] {
  const lines: string[] = [];
  for (const stats of all) {
    if (stats.count === 0) continue;
    const lateFraction = stats.late / stats.count;
    // Being late by less than one scheduling interval is timer granularity, not
    // a driver that cannot keep up. The first version flagged 82% of a perfectly
    // healthy 200/s run because it compared against a flat 1ms — at a 5ms
    // interval, essentially every request trips that.
    const meaningfullyLate = stats.maxLatenessMs > Math.max(intervalMs, 2) * 2;
    if (lateFraction > 0.01 && meaningfullyLate) {
      lines.push(
        `  ⚠ ${stats.kind}: the DRIVER fell behind on ${(lateFraction * 100).toFixed(1)}% of ` +
          `requests (worst ${stats.maxLatenessMs.toFixed(0)}ms late). Offered load was not ` +
          `what was asked for — lower --rate or add drivers before trusting these numbers.`,
      );
    }
    const queueing = stats.service.p99 - stats.inFlight.p99;
    if (queueing > Math.max(stats.inFlight.p99 * 0.25, 5)) {
      lines.push(
        `  · ${stats.kind}: p99 service ${stats.service.p99.toFixed(0)}ms vs in-flight ` +
          `${stats.inFlight.p99.toFixed(0)}ms — ${queueing.toFixed(0)}ms of that is QUEUEING, ` +
          `which a closed-loop test would not have shown at all.`,
      );
    }
  }
  return lines;
}
