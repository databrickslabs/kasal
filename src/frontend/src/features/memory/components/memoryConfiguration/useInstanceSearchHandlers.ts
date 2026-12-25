import { useRef } from 'react';
import type { UIEvent } from 'react';
import type { LakebaseInstancesState } from './useLakebaseInstances';

/** Event handlers for the Lakebase instance autocomplete: debounced search, open, and infinite scroll. */
export const useInstanceSearchHandlers = (instances: LakebaseInstancesState) => {
  const {
    lakebaseInstances,
    lakebaseInstancesLoading,
    instanceSearch,
    setInstanceSearch,
    instancePage,
    setInstancePage,
    instanceHasMore,
    loadLakebaseInstances,
  } = instances;
  const instanceSearchTimeout = useRef<ReturnType<typeof setTimeout> | null>(null);

  const handleInstanceInput = (value: string, reason: string) => {
    setInstanceSearch(value);
    if (reason === 'input') {
      if (instanceSearchTimeout.current) clearTimeout(instanceSearchTimeout.current);
      instanceSearchTimeout.current = setTimeout(() => {
        setInstancePage(1);
        loadLakebaseInstances(value, 1);
      }, 300);
    }
  };

  const handleInstanceOpen = () => {
    if (lakebaseInstances.length === 0 && !lakebaseInstancesLoading) {
      loadLakebaseInstances('', 1);
    }
  };

  const handleListboxScroll = (event: UIEvent<HTMLUListElement>) => {
    const listbox = event.currentTarget;
    if (
      listbox.scrollTop + listbox.clientHeight >= listbox.scrollHeight - 20 &&
      instanceHasMore &&
      !lakebaseInstancesLoading
    ) {
      const nextPage = instancePage + 1;
      setInstancePage(nextPage);
      loadLakebaseInstances(instanceSearch, nextPage, true);
    }
  };

  return { handleInstanceInput, handleInstanceOpen, handleListboxScroll };
};
