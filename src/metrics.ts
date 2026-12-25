/**
 * Tiny self-instrumentation registry. Tidemark exposes its own health on
 * /metrics in the exposition format and can scrape itself into its own TSDB,
 * so the dashboard and alert rules can watch the engine with the engine.
 */
type LabelValues = Record<string, string>;

function key(labels: LabelValues): string {
  return Object.keys(labels)
    .sort()
    .map((k) => `${k}="${labels[k]}"`)
    .join(',');
}

interface Family {
  name: string;
  help: string;
  type: 'counter' | 'gauge';
  values: Map<string, { labels: LabelValues; value: number }>;
  collect?: () => number;
}

export class Registry {
  private readonly families = new Map<string, Family>();

  private family(name: string, help: string, type: Family['type']): Family {
    let f = this.families.get(name);
    if (!f) this.families.set(name, (f = { name, help, type, values: new Map() }));
    return f;
  }

  counter(name: string, help: string) {
    const f = this.family(name, help, 'counter');
    return {
      inc: (labels: LabelValues = {}, by = 1): void => {
        const k = key(labels);
        const cur = f.values.get(k);
        if (cur) cur.value += by;
        else f.values.set(k, { labels, value: by });
      },
    };
  }

  gauge(name: string, help: string, collect?: () => number) {
    const f = this.family(name, help, 'gauge');
    if (collect) f.collect = collect;
    return {
      set: (value: number, labels: LabelValues = {}): void => {
        f.values.set(key(labels), { labels, value });
      },
    };
  }

  /** Flat samples for self-scraping. */
  samples(): Array<{ labels: Record<string, string>; value: number }> {
    const out: Array<{ labels: Record<string, string>; value: number }> = [];
    for (const f of this.families.values()) {
      if (f.collect) out.push({ labels: { __name__: f.name }, value: f.collect() });
      for (const { labels, value } of f.values.values()) {
        out.push({ labels: { __name__: f.name, ...labels }, value });
      }
    }
    return out;
  }

  exposition(): string {
    const lines: string[] = [];
    for (const f of this.families.values()) {
      lines.push(`# HELP ${f.name} ${f.help}`, `# TYPE ${f.name} ${f.type}`);
      if (f.collect) lines.push(`${f.name} ${f.collect()}`);
      for (const { labels, value } of f.values.values()) {
        const k = key(labels);
        lines.push(k ? `${f.name}{${k}} ${value}` : `${f.name} ${value}`);
      }
    }
    return lines.join('\n') + '\n';
  }
}
