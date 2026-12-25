import { QueryParseError } from '../errors.js';

export type TokenType =
  'ident' | 'number' | 'duration' | 'string' | 'op' | '(' | ')' | '{' | '}' | '[' | ']' | ',' | 'eof';

export interface Token {
  type: TokenType;
  value: string;
  pos: number;
}

const OPERATORS = ['==', '!=', '>=', '<=', '=~', '!~', '+', '-', '*', '/', '%', '^', '>', '<', '='];
const DURATION_RE = /^(\d+(ms|s|m|h|d|w|y))+/;
const NUMBER_RE = /^(0[xX][0-9a-fA-F]+|(\d+\.?\d*|\.\d+)([eE][-+]?\d+)?)/;
const IDENT_RE = /^[a-zA-Z_:][a-zA-Z0-9_:]*/;

export function tokenize(input: string): Token[] {
  const tokens: Token[] = [];
  let i = 0;
  while (i < input.length) {
    const ch = input[i]!;
    if (/\s/.test(ch)) {
      i++;
      continue;
    }
    if (ch === '#') {
      while (i < input.length && input[i] !== '\n') i++;
      continue;
    }
    if ('(){}[],'.includes(ch)) {
      tokens.push({ type: ch as TokenType, value: ch, pos: i });
      i++;
      continue;
    }
    if (ch === '"' || ch === "'") {
      const start = i;
      let value = '';
      i++;
      while (true) {
        const c = input[i];
        if (c === undefined) throw new QueryParseError('unterminated string', start);
        if (c === ch) {
          i++;
          break;
        }
        if (c === '\\') {
          const n = input[i + 1];
          const map: Record<string, string> = { n: '\n', t: '\t', '\\': '\\', '"': '"', "'": "'" };
          if (n === undefined || !(n in map)) throw new QueryParseError(`invalid escape "\\${n ?? ''}"`, i);
          value += map[n];
          i += 2;
          continue;
        }
        value += c;
        i++;
      }
      tokens.push({ type: 'string', value, pos: start });
      continue;
    }
    const rest = input.slice(i);
    if (/[0-9.]/.test(ch)) {
      const d = DURATION_RE.exec(rest);
      if (d && !/[a-zA-Z0-9_.]/.test(rest[d[0].length] ?? '')) {
        tokens.push({ type: 'duration', value: d[0], pos: i });
        i += d[0].length;
        continue;
      }
      const n = NUMBER_RE.exec(rest);
      if (n) {
        tokens.push({ type: 'number', value: n[0], pos: i });
        i += n[0].length;
        continue;
      }
    }
    const id = IDENT_RE.exec(rest);
    if (id) {
      tokens.push({ type: 'ident', value: id[0], pos: i });
      i += id[0].length;
      continue;
    }
    const op = OPERATORS.find((o) => rest.startsWith(o));
    if (op) {
      tokens.push({ type: 'op', value: op, pos: i });
      i += op.length;
      continue;
    }
    throw new QueryParseError(`unexpected character "${ch}"`, i);
  }
  tokens.push({ type: 'eof', value: '', pos: input.length });
  return tokens;
}
