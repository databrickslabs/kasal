import { useCallback, useState } from 'react';
import { apiClient } from '../../../../shared/api/client';
import type { LakebaseInstance, LakebaseInstancesPage } from './types';

const buildInstanceParams = (searchQuery: string, requestPage: number): Record<string, string | number> => {
  const params: Record<string, string | number> = {
    page: requestPage,
    page_size: 30,
  };
  if (searchQuery) {
    params.search = searchQuery;
  }
  return params;
};

/** Lakebase instance list: paged loading with server-side search. */
export const useLakebaseInstances = () => {
  const [lakebaseInstances, setLakebaseInstances] = useState<LakebaseInstance[]>([]);
  const [lakebaseInstancesLoading, setLakebaseInstancesLoading] = useState(false);
  const [instanceSearch, setInstanceSearch] = useState('');
  const [instancePage, setInstancePage] = useState(1);
  const [instanceHasMore, setInstanceHasMore] = useState(false);

  const loadLakebaseInstances = useCallback(async (search?: string, page?: number, append?: boolean) => {
    setLakebaseInstancesLoading(true);
    try {
      const params = buildInstanceParams(search !== undefined ? search : instanceSearch, page || 1);
      const response = await apiClient.get<LakebaseInstancesPage>('/database-management/lakebase/instances', { params });
      const newItems = response.data.items || [];
      if (append) {
        setLakebaseInstances(prev => [...prev, ...newItems]);
      } else {
        setLakebaseInstances(newItems);
      }
      setInstancePage(response.data.page || 1);
      setInstanceHasMore((response.data.page || 1) < (response.data.total_pages || 1));
    } catch (err) {
      console.error('Failed to load Lakebase instances:', err);
      if (!append) setLakebaseInstances([]);
    } finally {
      setLakebaseInstancesLoading(false);
    }
  }, [instanceSearch]);

  return {
    lakebaseInstances,
    lakebaseInstancesLoading,
    instanceSearch,
    setInstanceSearch,
    instancePage,
    setInstancePage,
    instanceHasMore,
    loadLakebaseInstances,
  };
};

export type LakebaseInstancesState = ReturnType<typeof useLakebaseInstances>;
