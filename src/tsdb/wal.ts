import fs from 'node:fs';
import path from 'node:path';
import { crc32 } from 'node:zlib';
import type { Labels } from '../labels.js';

/**
 * Write-ahead log for the in-memory head block.
 *
 * Record framing: [u32 payload length][u32 crc32(type + payload)][u8 type][payload]
 *
 * Every append request is written as one contiguous buffer followed by an
 * fdatasync (when fsync = 'always'), so an acknowledged write survives a crash.
 * A crash mid-write leaves a torn tail; replay detects it via the length/CRC
 * check and truncates the segment back to the last complete record.
 *
 * Segments rotate on every head flush. Once the flushed chunks are durably in
 * the chunk store, all segments older than the rotation point are deleted.
 */

export const REC_SERIES = 1;
export const REC_SAMPLES = 2;
const HEADER = 9;
const SAMPLE_BYTES = 20;

export interface WalSample {
  seriesId: number;
  t: number;
  v: number;
}

export type FsyncMode = 'always' | 'never';

export interface ReplayStats {
  segments: number;
  records: number;
  samples: number;
  truncatedBytes: number;
}

export interface ReplayHandlers {
  series(id: number, labels: Labels): void;
  samples(samples: WalSample[]): void;
}

function frame(type: number, payload: Buffer): Buffer {
  const out = Buffer.allocUnsafe(HEADER + payload.length);
  out.writeUInt32LE(payload.length, 0);
  out.writeUInt8(type, 8);
  payload.copy(out, HEADER);
  out.writeUInt32LE(crc32(out.subarray(8)), 4);
  return out;
}

export function encodeSeriesRecord(id: number, labels: Labels): Buffer {
  const json = Buffer.from(JSON.stringify(labels), 'utf8');
  const payload = Buffer.allocUnsafe(4 + json.length);
  payload.writeUInt32LE(id, 0);
  json.copy(payload, 4);
  return frame(REC_SERIES, payload);
}

export function encodeSamplesRecord(samples: readonly WalSample[]): Buffer {
  const payload = Buffer.allocUnsafe(4 + samples.length * SAMPLE_BYTES);
  payload.writeUInt32LE(samples.length, 0);
  let off = 4;
  for (const s of samples) {
    payload.writeUInt32LE(s.seriesId, off);
    payload.writeDoubleLE(s.t, off + 4);
    payload.writeDoubleLE(s.v, off + 12);
    off += SAMPLE_BYTES;
  }
  return frame(REC_SAMPLES, payload);
}

const SEGMENT_RE = /^(\d{8})\.wal$/;

function segmentName(index: number): string {
  return `${String(index).padStart(8, '0')}.wal`;
}

export class WAL {
  private fd: number | null = null;
  private current = 0;
  private bytesWritten = 0;

  private constructor(
    readonly dir: string,
    private readonly fsyncMode: FsyncMode,
  ) {}

  static open(dir: string, fsyncMode: FsyncMode = 'always'): WAL {
    fs.mkdirSync(dir, { recursive: true });
    return new WAL(dir, fsyncMode);
  }

  segments(): number[] {
    return fs
      .readdirSync(this.dir)
      .map((f) => SEGMENT_RE.exec(f))
      .filter((m): m is RegExpExecArray => m !== null)
      .map((m) => Number(m[1]))
      .sort((a, b) => a - b);
  }

  get currentSegment(): number {
    return this.current;
  }

  get totalBytesWritten(): number {
    return this.bytesWritten;
  }

  /**
   * Replays every segment in order and then opens a fresh segment for writing.
   * Torn or corrupt tails are truncated so later appends start on a clean boundary.
   */
  replay(handlers: ReplayHandlers): ReplayStats {
    const stats: ReplayStats = { segments: 0, records: 0, samples: 0, truncatedBytes: 0 };
    const segs = this.segments();
    for (const index of segs) {
      const file = path.join(this.dir, segmentName(index));
      const buf = fs.readFileSync(file);
      let off = 0;
      stats.segments++;
      while (off + HEADER <= buf.length) {
        const len = buf.readUInt32LE(off);
        const crc = buf.readUInt32LE(off + 4);
        const end = off + HEADER + len;
        if (end > buf.length) break;
        if (crc32(buf.subarray(off + 8, end)) !== crc) break;
        const type = buf.readUInt8(off + 8);
        const payload = buf.subarray(off + HEADER, end);
        if (type === REC_SERIES) {
          const id = payload.readUInt32LE(0);
          handlers.series(id, JSON.parse(payload.subarray(4).toString('utf8')) as Labels);
        } else if (type === REC_SAMPLES) {
          const n = payload.readUInt32LE(0);
          const samples: WalSample[] = new Array(n);
          for (let i = 0; i < n; i++) {
            const p = 4 + i * SAMPLE_BYTES;
            samples[i] = {
              seriesId: payload.readUInt32LE(p),
              t: payload.readDoubleLE(p + 4),
              v: payload.readDoubleLE(p + 12),
            };
          }
          stats.samples += n;
          handlers.samples(samples);
        } else {
          break; // unknown record type: treat as corruption
        }
        stats.records++;
        off = end;
      }
      if (off < buf.length) {
        stats.truncatedBytes += buf.length - off;
        fs.truncateSync(file, off);
      }
    }
    this.openSegment((segs.at(-1) ?? 0) + 1);
    return stats;
  }

  private openSegment(index: number): void {
    if (this.fd !== null) {
      fs.fsyncSync(this.fd);
      fs.closeSync(this.fd);
    }
    this.current = index;
    this.fd = fs.openSync(path.join(this.dir, segmentName(index)), 'a');
    this.syncDir();
  }

  private syncDir(): void {
    try {
      const dfd = fs.openSync(this.dir, 'r');
      fs.fsyncSync(dfd);
      fs.closeSync(dfd);
    } catch {
      // directory fsync is not supported on every platform
    }
  }

  /** Writes the buffers as one contiguous write, then fsyncs according to policy. */
  write(records: readonly Buffer[]): void {
    if (this.fd === null) throw new Error('WAL is not open (call replay() first)');
    if (records.length === 0) return;
    const buf = records.length === 1 ? records[0]! : Buffer.concat(records);
    let off = 0;
    while (off < buf.length) off += fs.writeSync(this.fd, buf, off, buf.length - off);
    if (this.fsyncMode === 'always') fs.fdatasyncSync(this.fd);
    this.bytesWritten += buf.length;
  }

  /** Starts a new segment and returns its index. Older segments stay until removeSegmentsBefore(). */
  rotate(): number {
    this.openSegment(this.current + 1);
    return this.current;
  }

  removeSegmentsBefore(index: number): number {
    let removed = 0;
    for (const seg of this.segments()) {
      if (seg >= index) break;
      fs.rmSync(path.join(this.dir, segmentName(seg)), { force: true });
      removed++;
    }
    if (removed > 0) this.syncDir();
    return removed;
  }

  close(): void {
    if (this.fd === null) return;
    fs.fsyncSync(this.fd);
    fs.closeSync(this.fd);
    this.fd = null;
  }
}
