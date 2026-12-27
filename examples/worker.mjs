export function summarize(rows) {
  return rows.map(({ id, text }) => ({
    id,
    words: text.trim().split(/\s+/u).filter(Boolean).length,
  }));
}
