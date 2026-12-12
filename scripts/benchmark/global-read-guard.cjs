'use strict';
function compare(a, b) {
  if (a.commit !== b.commit) return a.commit < b.commit ? -1 : 1;
  if (a.prepare !== b.prepare) return a.prepare < b.prepare ? -1 : 1;
  return 0;
}
class GlobalReadGuard {
  constructor() {
    this.last = null;
    this.boundary = null;
    this.pageIndex = 0;
    this.overlaps = 0;
    this.positionViolations = 0;
    this.targetDuplicateIds = 0;
    this.targetIds = new Set();
  }
  beginPage() { this.boundary = this.last; this.pageIndex = 0; }
  accept(event, isTarget) {
    const position = { commit: BigInt(event.position.commit), prepare: BigInt(event.position.prepare) };
    const first = this.pageIndex++ === 0;
    if (first && this.boundary && compare(position, this.boundary.position) === 0 && event.id === this.boundary.id) {
      this.overlaps++;
      return false;
    }
    if (this.last && compare(position, this.last.position) <= 0) this.positionViolations++;
    this.last = { position, id: event.id };
    if (isTarget) {
      if (this.targetIds.has(event.id)) this.targetDuplicateIds++;
      this.targetIds.add(event.id);
    }
    return true;
  }
}
module.exports = { GlobalReadGuard };
