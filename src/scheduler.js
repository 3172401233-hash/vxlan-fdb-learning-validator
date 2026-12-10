// Deterministic virtual-time event scheduler (binary min-heap).
export class Scheduler {
  constructor() {
    this.now = 0;
    this.heap = [];
    this.seq = 0;
  }

  schedule(delayMs, fn) {
    const ev = { at: this.now + delayMs, seq: this.seq++, fn };
    const h = this.heap;
    h.push(ev);
    let i = h.length - 1;
    while (i > 0) {
      const p = (i - 1) >> 1;
      if (h[p].at < ev.at || (h[p].at === ev.at && h[p].seq < ev.seq)) break;
      h[i] = h[p];
      i = p;
    }
    h[i] = ev;
    return ev;
  }

  pop() {
    const h = this.heap;
    const top = h[0];
    const last = h.pop();
    if (h.length > 0) {
      h[0] = last;
      let i = 0;
      for (;;) {
        const l = 2 * i + 1;
        const r = l + 1;
        let m = i;
        if (l < h.length && (h[l].at < h[m].at || (h[l].at === h[m].at && h[l].seq < h[m].seq))) m = l;
        if (r < h.length && (h[r].at < h[m].at || (h[r].at === h[m].at && h[r].seq < h[m].seq))) m = r;
        if (m === i) break;
        const t = h[i];
        h[i] = h[m];
        h[m] = t;
        i = m;
      }
    }
    return top;
  }

  run(untilMs) {
    while (this.heap.length > 0 && this.heap[0].at <= untilMs) {
      const ev = this.pop();
      this.now = ev.at;
      ev.fn();
    }
    this.now = untilMs;
  }
}
