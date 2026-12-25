import { useRef } from 'react';

/** DOM refs the catalog needs: the search box, the two file inputs, and each tab's first card. */
export function useCatalogRefs() {
  const searchInput = useRef<HTMLInputElement>(null);
  const flowFileInput = useRef<HTMLInputElement>(null);
  const bulkFileInput = useRef<HTMLInputElement>(null);
  const firstCard = {
    crew: useRef<HTMLDivElement>(null),
    flow: useRef<HTMLDivElement>(null),
    agent: useRef<HTMLDivElement>(null),
    task: useRef<HTMLDivElement>(null),
  };
  return { searchInput, flowFileInput, bulkFileInput, firstCard };
}
