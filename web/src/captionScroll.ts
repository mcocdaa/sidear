type Viewport = Pick<HTMLElement, 'scrollTop' | 'scrollHeight' | 'clientHeight'>;

/** Layout growth can arrive before the scroll event from our last jump. */
export class CaptionScroll {
  private lastTop = 0;
  private paused = false;

  onScroll(view: Viewport): boolean {
    const awayFromEnd = view.scrollHeight - view.clientHeight - view.scrollTop > 48;
    this.paused = awayFromEnd && (this.paused || view.scrollTop < this.lastTop - 1);
    this.lastTop = view.scrollTop;
    return this.paused;
  }

  follow(view: Viewport): void {
    if (this.paused) return;
    view.scrollTop = Math.max(0, view.scrollHeight - view.clientHeight);
    this.lastTop = view.scrollTop;
  }

  resume(view: Viewport): void {
    this.paused = false;
    this.follow(view);
  }
}
