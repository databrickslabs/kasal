import { useEffect, useRef, useState } from 'react';
import { LogEntry, executionLogService } from '../../../../api/execution/ExecutionLogs';
import { buildDisplayLogs, filterEmptyLogs, sortByTimestamp, toDisplayLogs } from './logPipeline';

const LOG_PAGE_SIZE = 1000;

// Loads, pages, refreshes and auto-scrolls the execution log list for the dialog
export const useShowLogs = (logs: LogEntry[], jobId: string) => {
  const [localLogs, setLocalLogs] = useState<LogEntry[]>(logs);
  const [processedLogs, setProcessedLogs] = useState<LogEntry[]>([]);
  const [isLoadingMore, setIsLoadingMore] = useState(false);
  const [offset, setOffset] = useState(0);
  const [hasMore, setHasMore] = useState(true);
  const [isRefreshing, setIsRefreshing] = useState(false);
  const [autoScroll, setAutoScroll] = useState(true);
  const scrollContainerRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    // Sort logs by timestamp and filter empty ones
    const filteredLogs = filterEmptyLogs(sortByTimestamp(logs));
    setLocalLogs(filteredLogs);
    setProcessedLogs(buildDisplayLogs(filteredLogs));
  }, [logs]);

  useEffect(() => {
    if (autoScroll && scrollContainerRef.current) {
      scrollContainerRef.current.scrollTop = scrollContainerRef.current.scrollHeight;
    }
  }, [processedLogs, autoScroll]);

  const loadMoreLogs = async () => {
    if (isLoadingMore || !hasMore) return;

    try {
      setIsLoadingMore(true);
      const nextOffset = offset + LOG_PAGE_SIZE;
      const moreLogs = await executionLogService.getHistoricalLogs(jobId, LOG_PAGE_SIZE, nextOffset);

      if (moreLogs.length === 0) {
        setHasMore(false);
      } else {
        const updatedLogs = [...localLogs, ...toDisplayLogs(moreLogs)];
        setLocalLogs(updatedLogs);
        setProcessedLogs(buildDisplayLogs(updatedLogs));
        setOffset(nextOffset);
      }
    } catch (error) {
      console.error('Error loading more logs:', error);
    } finally {
      setIsLoadingMore(false);
    }
  };

  const handleScroll = () => {
    if (!scrollContainerRef.current) return;

    const { scrollTop, scrollHeight, clientHeight } = scrollContainerRef.current;

    // Check if user has scrolled up
    const isAtBottom = scrollHeight - scrollTop - clientHeight < 50;
    setAutoScroll(isAtBottom);

    // Load more when scrolled near top
    if (scrollTop < 50 && !isLoadingMore && hasMore) {
      loadMoreLogs();
    }
  };

  const handleRefresh = async () => {
    try {
      setIsRefreshing(true);
      const latestLogs = await executionLogService.getHistoricalLogs(jobId, LOG_PAGE_SIZE, 0);
      const convertedLogs = toDisplayLogs(latestLogs);

      // Compare if there are actual new logs to avoid unnecessary state updates
      const currentLogIds = new Set(localLogs.map(log => log.id));
      const hasNewLogs = convertedLogs.some(log => !currentLogIds.has(log.id));

      if (hasNewLogs || convertedLogs.length !== localLogs.length) {
        setLocalLogs(convertedLogs);
        setProcessedLogs(buildDisplayLogs(convertedLogs));
        setOffset(0);
        setHasMore(true);
        setAutoScroll(true);
      }
    } catch (error) {
      console.error('Error refreshing logs:', error);
    } finally {
      setIsRefreshing(false);
    }
  };

  return {
    processedLogs,
    isLoadingMore,
    isRefreshing,
    autoScroll,
    scrollContainerRef,
    handleScroll,
    handleRefresh,
  };
};
