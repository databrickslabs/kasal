/**
 * Share a workspace-wide list read across the components that ask for it.
 *
 * Opening the workflow page mounted a handful of components that each read the
 * same lists: on kasal-test2 one page load sent GET /crews five times (80 KB
 * each), /models/enabled four times, /groups/my-groups eight times and
 * /tools/enabled twice, spread over about ten seconds. `shareInFlight` only
 * joins requests that overlap; these mostly did not.
 *
 * So a read here is shared while it is in flight AND for a short window after
 * it succeeds. The window is short on purpose (these lists change when someone
 * edits them, and every write through the shared client drops the reads under
 * the same resource: see `forgetSharedReadsUnder`), a failure is
 * never kept, and the key carries the tab's teamspace, because the same URL
 * answers differently per teamspace. Each caller gets its own copy of the data,
 * so one caller sorting or editing a list cannot change what another sees.
 */
import { getTabGroupId } from './tabGroup';

/** How long a successful read is reused. */
export const SHARED_READ_TTL_MS = 10_000;

interface Entry {
  data: Promise<unknown>;
  /** When the entry stops being reused; Infinity while the read is in flight. */
  expires: number;
}

const entries = new Map<string, Entry>();

const keyFor = (url: string): string => `${getTabGroupId() ?? ''}\u0000${url}`;
const urlOf = (key: string): string => key.slice(key.indexOf('\u0000') + 1);

/**
 * `load()` once per teamspace and URL within the window; every caller gets a
 * copy of the response data. `load` is the caller's own GET, so each call site
 * keeps its client and its error handling.
 */
export function readShared<T>(url: string, load: () => Promise<{ data: T }>): Promise<T> {
  const key = keyFor(url);
  const now = Date.now();
  let entry = entries.get(key);
  if (!entry || entry.expires <= now) {
    const created: Entry = { data: Promise.resolve(), expires: Infinity };
    created.data = Promise.resolve()
      .then(load)
      .then(
        (response) => {
          if (entries.get(key) === created) created.expires = Date.now() + SHARED_READ_TTL_MS;
          return response.data;
        },
        (error: unknown) => {
          if (entries.get(key) === created) entries.delete(key);
          throw error;
        },
      );
    entries.set(key, created);
    entry = created;
  }
  return entry.data.then((data) => structuredClone(data) as T);
}

/** The first path segment: `/crews/12/tasks?x=1` and `/crews` are both `crews`. */
const resourceOf = (url: string): string => {
  const path = url.replace(/^[a-z]+:\/\/[^/]+/i, '').replace(/^\/api\/v1/, '');
  return path.split(/[/?#]/).find(Boolean) ?? '';
};

/**
 * Drop the shared reads of the resource a write targets, in every teamspace: a
 * POST /crews or a PUT /tools/7 must not be followed by a list from before it.
 * The shared client calls this for every write, before it is sent and again
 * when it settles (a read started in between could otherwise keep the old list).
 */
export function forgetSharedReadsUnder(writeUrl: string | undefined): void {
  if (!writeUrl || entries.size === 0) return;
  const resource = resourceOf(writeUrl);
  if (!resource) return;
  for (const key of [...entries.keys()]) {
    if (resourceOf(urlOf(key)) === resource) entries.delete(key);
  }
}

/** Drop every shared read (tests). */
export function clearSharedReads(): void {
  entries.clear();
}
