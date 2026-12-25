/**
 * Gorilla-style chunk compression (Pelkonen et al., "Gorilla: A Fast, Scalable,
 * In-Memory Time Series Database", VLDB 2015), adapted the way Prometheus does:
 *
 *  - timestamps (integer milliseconds) use delta-of-delta encoding with
 *    variable-width buckets, so a perfectly regular scrape interval costs 1 bit;
 *  - values use XOR against the previous value, re-using the previous
 *    leading/trailing-zero window when it still fits, so an unchanged value
 *    costs 1 bit and slowly changing gauges cost a handful.
 *
 * Layout: [u16 sample count][bit stream]. The count lives in the header so an
 * append-only encoder can be snapshotted at any point and decoded safely.
 */

const f64 = new Float64Array(1);
const u64 = new BigUint64Array(f64.buffer);

export function floatToBits(value: number): bigint {
  f64[0] = value;
  return u64[0] as bigint;
}

export function bitsToFloat(bits: bigint): number {
  u64[0] = bits;
  return f64[0] as number;
}

const MASK64 = (1n << 64n) - 1n;

function clz64(x: bigint): number {
  const hi = Number(x >> 32n);
  if (hi !== 0) return Math.clz32(hi);
  return 32 + Math.clz32(Number(x & 0xffffffffn));
}

function ctz32(x: number): number {
  return 31 - Math.clz32(x & -x);
}

function ctz64(x: bigint): number {
  const lo = Number(x & 0xffffffffn);
  if (lo !== 0) return ctz32(lo);
  return 32 + ctz32(Number(x >> 32n));
}

export const MAX_CHUNK_SAMPLES = 0xffff;

export class BitWriter {
  private buf: Uint8Array;
  private bitLen = 0;

  constructor(initialBytes = 64) {
    this.buf = new Uint8Array(initialBytes);
  }

  get lengthBits(): number {
    return this.bitLen;
  }

  private ensure(extraBits: number): void {
    const needed = Math.ceil((this.bitLen + extraBits) / 8);
    if (needed <= this.buf.length) return;
    let size = this.buf.length * 2;
    while (size < needed) size *= 2;
    const next = new Uint8Array(size);
    next.set(this.buf);
    this.buf = next;
  }

  writeBit(bit: 0 | 1): void {
    this.ensure(1);
    if (bit) this.buf[this.bitLen >>> 3]! |= 0x80 >>> (this.bitLen & 7);
    this.bitLen++;
  }

  /** Writes the low `n` bits of `value` (n <= 32), most significant first. */
  writeBits(value: number, n: number): void {
    this.ensure(n);
    for (let i = n - 1; i >= 0; i--) {
      if ((value >>> i) & 1) this.buf[this.bitLen >>> 3]! |= 0x80 >>> (this.bitLen & 7);
      this.bitLen++;
    }
  }

  /** Writes the low `n` bits of a bigint (n <= 64). */
  writeBigBits(value: bigint, n: number): void {
    if (n > 32) {
      this.writeBits(Number((value >> 32n) & 0xffffffffn), n - 32);
      this.writeBits(Number(value & 0xffffffffn), 32);
    } else {
      this.writeBits(Number(value & 0xffffffffn), n);
    }
  }

  setByte(index: number, value: number): void {
    this.ensure(Math.max(0, (index + 1) * 8 - this.bitLen));
    this.buf[index] = value;
    if (this.bitLen < (index + 1) * 8) this.bitLen = (index + 1) * 8;
  }

  bytes(): Uint8Array {
    return this.buf.slice(0, Math.ceil(this.bitLen / 8));
  }
}

export class BitReader {
  private pos = 0;
  constructor(
    private readonly buf: Uint8Array,
    startByte = 0,
  ) {
    this.pos = startByte * 8;
  }

  readBit(): 0 | 1 {
    if (this.pos >= this.buf.length * 8) throw new RangeError('chunk truncated');
    const bit = (this.buf[this.pos >>> 3]! >>> (7 - (this.pos & 7))) & 1;
    this.pos++;
    return bit as 0 | 1;
  }

  readBits(n: number): number {
    let v = 0;
    for (let i = 0; i < n; i++) v = ((v << 1) | this.readBit()) >>> 0;
    return v;
  }

  readBigBits(n: number): bigint {
    if (n > 32) {
      const hi = BigInt(this.readBits(n - 32));
      const lo = BigInt(this.readBits(32));
      return (hi << 32n) | lo;
    }
    return BigInt(this.readBits(n));
  }
}

/**
 * Maps an n-bit two's-complement field back to a signed value using the bucket
 * range (-(2^(n-1)) + 1 .. 2^(n-1)), matching the encoder's bucket bounds.
 */
function signExtend(v: number, bits: number): number {
  return v > 1 << (bits - 1) ? v - (1 << bits) : v;
}

// Delta-of-delta buckets: [prefix bits, prefix length, value bits, min, max]
const DOD_BUCKETS: ReadonlyArray<readonly [number, number, number, number, number]> = [
  [0b10, 2, 7, -63, 64],
  [0b110, 3, 9, -255, 256],
  [0b1110, 4, 12, -2047, 2048],
];

export class ChunkEncoder {
  private readonly w = new BitWriter();
  private n = 0;
  private prevT = 0;
  private prevDelta = 0;
  private prevBits = 0n;
  private leading = 0xff; // 0xff = no previous window
  private trailing = 0;
  private _minT = 0;

  constructor() {
    this.w.writeBits(0, 16);
  }

  get count(): number {
    return this.n;
  }
  get minT(): number {
    return this._minT;
  }
  get maxT(): number {
    return this.prevT;
  }
  get sizeBytes(): number {
    return Math.ceil(this.w.lengthBits / 8);
  }

  /** Appends a sample. Timestamps must be strictly increasing integers (ms). */
  append(t: number, v: number): void {
    if (!Number.isSafeInteger(t)) throw new RangeError(`timestamp must be an integer, got ${t}`);
    if (this.n >= MAX_CHUNK_SAMPLES) throw new RangeError('chunk is full');
    if (this.n > 0 && t <= this.prevT) throw new RangeError('timestamps must be strictly increasing');
    const bits = floatToBits(v);
    if (this.n === 0) {
      this.w.writeBigBits(BigInt.asUintN(64, BigInt(t)), 64);
      this.w.writeBigBits(bits, 64);
      this._minT = t;
    } else if (this.n === 1) {
      const delta = t - this.prevT;
      if (delta >= 2 ** 32) throw new RangeError('first delta exceeds 32 bits');
      this.w.writeBits(delta, 32);
      this.prevDelta = delta;
      this.writeValue(bits);
    } else {
      const delta = t - this.prevT;
      const dod = delta - this.prevDelta;
      this.writeDod(dod);
      this.prevDelta = delta;
      this.writeValue(bits);
    }
    this.prevT = t;
    this.prevBits = bits;
    this.n++;
    this.w.setByte(0, (this.n >>> 8) & 0xff);
    this.w.setByte(1, this.n & 0xff);
  }

  private writeDod(dod: number): void {
    if (dod === 0) {
      this.w.writeBit(0);
      return;
    }
    for (const [prefix, prefixLen, valueBits, min, max] of DOD_BUCKETS) {
      if (dod >= min && dod <= max) {
        this.w.writeBits(prefix, prefixLen);
        this.w.writeBits(dod & ((1 << valueBits) - 1), valueBits);
        return;
      }
    }
    this.w.writeBits(0b1111, 4);
    this.w.writeBigBits(BigInt.asUintN(64, BigInt(dod)), 64);
  }

  private writeValue(bits: bigint): void {
    const xor = (bits ^ this.prevBits) & MASK64;
    if (xor === 0n) {
      this.w.writeBit(0);
      return;
    }
    this.w.writeBit(1);
    let leading = clz64(xor);
    const trailing = ctz64(xor);
    if (leading > 31) leading = 31; // must fit in 5 bits
    if (this.leading !== 0xff && leading >= this.leading && trailing >= this.trailing) {
      this.w.writeBit(0);
      const sig = 64 - this.leading - this.trailing;
      this.w.writeBigBits(xor >> BigInt(this.trailing), sig);
      return;
    }
    this.leading = leading;
    this.trailing = trailing;
    const sig = 64 - leading - trailing;
    this.w.writeBit(1);
    this.w.writeBits(leading, 5);
    this.w.writeBits(sig === 64 ? 0 : sig, 6); // 0 encodes 64
    this.w.writeBigBits(xor >> BigInt(trailing), sig);
  }

  /** Snapshot of the encoded bytes; safe to call at any time and keep appending. */
  bytes(): Uint8Array {
    return this.w.bytes();
  }
}

export function chunkSampleCount(data: Uint8Array): number {
  if (data.length < 2) return 0;
  return ((data[0] as number) << 8) | (data[1] as number);
}

/** Decodes a chunk into parallel timestamp/value arrays. */
export function decodeChunk(data: Uint8Array): { timestamps: number[]; values: number[] } {
  const n = chunkSampleCount(data);
  const timestamps = new Array<number>(n);
  const values = new Array<number>(n);
  if (n === 0) return { timestamps, values };
  const r = new BitReader(data, 2);
  let t = Number(BigInt.asIntN(64, r.readBigBits(64)));
  let bits = r.readBigBits(64);
  timestamps[0] = t;
  values[0] = bitsToFloat(bits);
  let delta = 0;
  let leading = 0;
  let trailing = 0;
  for (let i = 1; i < n; i++) {
    if (i === 1) {
      delta = r.readBits(32);
    } else {
      // Unary prefix: count leading 1 bits (max 4) to select the bucket.
      let ones = 0;
      while (ones < 4 && r.readBit() === 1) ones++;
      let dod = 0;
      if (ones === 1) dod = signExtend(r.readBits(7), 7);
      else if (ones === 2) dod = signExtend(r.readBits(9), 9);
      else if (ones === 3) dod = signExtend(r.readBits(12), 12);
      else if (ones === 4) dod = Number(BigInt.asIntN(64, r.readBigBits(64)));
      delta += dod;
    }
    t += delta;
    if (r.readBit() === 1) {
      if (r.readBit() === 1) {
        leading = r.readBits(5);
        let sig = r.readBits(6);
        if (sig === 0) sig = 64;
        trailing = 64 - leading - sig;
      }
      const sig = 64 - leading - trailing;
      const xor = r.readBigBits(sig) << BigInt(trailing);
      bits = (bits ^ xor) & MASK64;
    }
    timestamps[i] = t;
    values[i] = bitsToFloat(bits);
  }
  return { timestamps, values };
}

/** Encodes complete arrays in one go (used by compaction). */
export function encodeSamples(timestamps: readonly number[], values: readonly number[]): ChunkEncoder {
  const enc = new ChunkEncoder();
  for (let i = 0; i < timestamps.length; i++) enc.append(timestamps[i] as number, values[i] as number);
  return enc;
}
