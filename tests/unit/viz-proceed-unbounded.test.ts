/**
 * The dashboard refreshes itself every two seconds. A two-click button that the
 * refresh writes again loses its first click, so the boundary guard's "Proceed
 * unbounded" could only be confirmed by two clicks between two refreshes.
 * Runs the page's own script against a minimal document.
 */
import { describe, it, expect, afterEach } from 'vitest';
import vm from 'node:vm';
import Fastify, { type FastifyInstance } from 'fastify';

import { registerLedgerVizRoutes, type LedgerVizDeps } from '../../src/http/ledger-viz-route.ts';

/** As much of a DOM element as the page's script touches. Like in a browser, writing its content replaces the button inside. */
class PageElement {
  className = ''; title = ''; value = ''; disabled = false;
  style: Record<string, string> = {};
  dataset: Record<string, string> = {};
  classList = { add(): void {}, remove(): void {}, toggle(): void {}, contains: (): boolean => false };
  button: PageElement | null = null;
  #content = '';
  get innerHTML(): string { return this.#content; }
  set innerHTML(html: string) {
    this.#content = html;
    this.button = html.includes('<button') ? new PageElement() : null;
  }
  get textContent(): string { return this.#content; }
  set textContent(text: string) { this.#content = text; this.button = null; }
  addEventListener(): void {}
  querySelector(): PageElement | null { return this.button; }
  querySelectorAll(): PageElement[] { return []; }
}

interface Page { tick(): Promise<void>; allowUnbounded(button: PageElement): Promise<void>; }

describe('dashboard: "Proceed unbounded"', () => {
  let app: FastifyInstance;
  afterEach(() => app.close());

  /** Loads /viz while the engine waits at the boundary guard; returns the page, its elements and the POST requests it sends. */
  const openPage = async (allowAnswer: unknown): Promise<{ page: Page; element: (id: string) => PageElement; posts: string[] }> => {
    app = Fastify({ logger: false });
    registerLedgerVizRoutes(app, {} as LedgerVizDeps);
    const script = (await app.inject({ url: '/viz' })).body.match(/<script>([\s\S]*)<\/script>/)![1];

    const elements = new Map<string, PageElement>();
    const element = (id: string): PageElement => {
      if (!elements.has(id)) elements.set(id, new PageElement());
      return elements.get(id)!;
    };
    const posts: string[] = [];
    const answers: Record<string, unknown> = {
      '/stats': { status: 'paused', pauseReason: 'boundary-unset', totalRowsInserted: 0, totalDocsSkipped: 0, dedupWorks: null },
      '/api/chunks': { chunks: [], summary: { total: 0, byStatus: {}, docsDone: 0, perCollection: [] } },
      '/control/allow-unbounded': allowAnswer,
    };
    const page = vm.createContext({
      document: { getElementById: element, querySelectorAll: () => [], title: '' },
      localStorage: { getItem: () => null, setItem: () => {} },
      fetch: async (path: string, init?: { method?: string }) => {
        if (init?.method === 'POST') posts.push(path);
        return { ok: true, status: 200, json: async () => answers[path] ?? {} };
      },
      setInterval: () => 0, clearInterval: () => {}, setTimeout: () => 0, clearTimeout: () => {},
    });
    vm.runInContext('var window = globalThis;', page);
    vm.runInContext(script, page);
    return { page: page as unknown as Page, element, posts };
  };

  it('a second click confirms, also when the page has refreshed itself after the first one', async () => {
    const { page, element, posts } = await openPage({ allowed: true });
    await page.tick();
    await page.allowUnbounded(element('pause-hint').button!);
    expect(posts).toEqual([]); // one click never starts the run

    await page.tick();
    await page.allowUnbounded(element('pause-hint').button!);
    expect(posts).toEqual(['/control/allow-unbounded']);
  });

  it('after a refused request the button works again', async () => {
    const { page, element, posts } = await openPage({ allowed: false, reason: 'MongoDB does not answer' });
    await page.tick();
    const click = (): Promise<void> => page.allowUnbounded(element('pause-hint').button!);
    await click();
    await click();
    await page.tick();

    expect(element('pause-hint').button!.disabled).toBe(false);
    await click();
    await click();
    expect(posts).toEqual(['/control/allow-unbounded', '/control/allow-unbounded']);
  });
});
