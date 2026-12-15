import { describe, it, expect } from 'vitest';
import { shareInFlight, inFlightCount } from './inFlight';

function deferred<T>() {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

describe('shareInFlight', () => {
  it('runs one load for concurrent callers on the same key', async () => {
    const gate = deferred<string>();
    let loads = 0;
    const load = () => {
      loads += 1;
      return gate.promise;
    };

    const a = shareInFlight('k1', load);
    const b = shareInFlight('k1', load);
    gate.resolve('value');

    await expect(a).resolves.toBe('value');
    await expect(b).resolves.toBe('value');
    expect(loads).toBe(1);
  });

  it('does not share across different keys', async () => {
    let loads = 0;
    const load = async () => {
      loads += 1;
      return loads;
    };
    await Promise.all([shareInFlight('k-a', load), shareInFlight('k-b', load)]);
    expect(loads).toBe(2);
  });

  it('forgets the entry once settled, so a later call asks again', async () => {
    let loads = 0;
    const load = async () => {
      loads += 1;
      return loads;
    };
    await shareInFlight('k-later', load);
    await shareInFlight('k-later', load);
    expect(loads).toBe(2);
    expect(inFlightCount()).toBe(0);
  });

  it('clears the entry on failure and lets the next call retry', async () => {
    let attempts = 0;
    const load = async () => {
      attempts += 1;
      if (attempts === 1) throw new Error('network');
      return 'ok';
    };
    const first = shareInFlight('k-fail', load);
    const second = shareInFlight('k-fail', load);
    await expect(first).rejects.toThrow('network');
    await expect(second).rejects.toThrow('network');
    expect(attempts).toBe(1);

    await expect(shareInFlight('k-fail', load)).resolves.toBe('ok');
    expect(attempts).toBe(2);
  });

  it('lets one caller abort without cancelling the shared request for others', async () => {
    const gate = deferred<string>();
    const load = () => gate.promise;
    const controller = new AbortController();

    const impatient = shareInFlight('k-abort', load, controller.signal);
    const patient = shareInFlight('k-abort', load);
    controller.abort(new Error('caller left'));

    await expect(impatient).rejects.toThrow('caller left');
    gate.resolve('still delivered');
    await expect(patient).resolves.toBe('still delivered');
  });

  it('rejects immediately when the signal is already aborted', async () => {
    const controller = new AbortController();
    controller.abort(new Error('early'));
    await expect(shareInFlight('k-early', async () => 'x', controller.signal)).rejects.toThrow('early');
  });
});
