// Vitest setup file
// Adds custom matchers for asserting on DOM nodes.
import '@testing-library/jest-dom/vitest';
import { beforeEach, vi } from 'vitest';

// Shared list reads (shared/api/sharedReads.ts) live for a few seconds; a test
// must not be answered from a read an earlier test made. Imported in the hook
// so it is the same module instance (and mocks) the test itself sees.
beforeEach(async () => {
  (await import('./shared/api/sharedReads')).clearSharedReads();
});

// Mock window.matchMedia
Object.defineProperty(window, 'matchMedia', {
  writable: true,
  value: vi.fn().mockImplementation(query => ({
    matches: false,
    media: query,
    onchange: null,
    addListener: vi.fn(), // deprecated
    removeListener: vi.fn(), // deprecated
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
    dispatchEvent: vi.fn(),
  })),
});

// Mock axios to prevent ES module issues
vi.mock('axios', async (importOriginal) => {
  const actual = await importOriginal<typeof import('axios')>();

  const mockAxios = {
    get: vi.fn(() => Promise.resolve({ data: {} })),
    post: vi.fn(() => Promise.resolve({ data: {} })),
    put: vi.fn(() => Promise.resolve({ data: {} })),
    delete: vi.fn(() => Promise.resolve({ data: {} })),
    patch: vi.fn(() => Promise.resolve({ data: {} })),
    interceptors: {
      request: {
        use: vi.fn(),
        eject: vi.fn(),
      },
      response: {
        use: vi.fn(),
        eject: vi.fn(),
      },
    },
  };

  return {
    ...actual,
    default: {
      ...mockAxios,
      create: vi.fn(() => mockAxios),
    },
  };
});
