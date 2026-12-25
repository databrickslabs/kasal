import { useCallback, useRef, useState } from 'react';
import { apiClient } from '../../../../shared/api/client';
import type { LakebaseInstanceOption } from './databaseManagementTypes';

interface InstancePage {
  items: LakebaseInstanceOption[];
  total: number;
  page: number;
  total_pages: number;
}

/** Query params for one page; the search term is sent only when set. */
function instancePageParams(page: number, searchQuery: string): Record<string, string | number> {
  const params: Record<string, string | number> = {
    page,
    page_size: 30,
  };
  if (searchQuery) {
    params.search = searchQuery;
  }
  return params;
}

/** Whether the server reports a page after `page`. */
function hasMorePages(page: number | undefined, totalPages: number | undefined): boolean {
  return (page || 1) < (totalPages || 1);
}

/** Instance list state for the Lakebase instance picker (search, paging, load). */
export function useLakebaseInstanceOptions() {
  const [lakebaseInstances, setLakebaseInstances] = useState<LakebaseInstanceOption[]>([]);
  const [loadingInstances, setLoadingInstances] = useState(false);
  const [instanceLoadError, setInstanceLoadError] = useState(false);
  const [instanceSearch, setInstanceSearch] = useState('');
  const [instancePage, setInstancePage] = useState(1);
  const [instanceHasMore, setInstanceHasMore] = useState(false);
  const instanceSearchTimeout = useRef<ReturnType<typeof setTimeout> | null>(null);

  const loadLakebaseInstances = useCallback(async (search?: string, page?: number, append?: boolean) => {
    try {
      setLoadingInstances(true);
      setInstanceLoadError(false);
      const requestPage = page || 1;
      const searchQuery = search !== undefined ? search : instanceSearch;
      const response = await apiClient.get<InstancePage>('/database-management/lakebase/instances', {
        params: instancePageParams(requestPage, searchQuery),
      });
      const newItems = response.data.items || [];
      if (append) {
        setLakebaseInstances(prev => [...prev, ...newItems]);
      } else {
        setLakebaseInstances(newItems);
      }
      setInstancePage(response.data.page || 1);
      setInstanceHasMore(hasMorePages(response.data.page, response.data.total_pages));
    } catch (err) {
      console.error('Failed to load Lakebase instances:', err);
      setInstanceLoadError(true);
      if (!append) setLakebaseInstances([]);
    } finally {
      setLoadingInstances(false);
    }
  }, [instanceSearch]);

  return {
    instances: lakebaseInstances,
    loadingInstances,
    instanceLoadError,
    instanceSearch,
    setInstanceSearch,
    instancePage,
    setInstancePage,
    instanceHasMore,
    instanceSearchTimeout,
    loadLakebaseInstances,
  };
}

export type LakebaseInstanceOptions = ReturnType<typeof useLakebaseInstanceOptions>;
