import React, { useState, useMemo, useCallback } from 'react';
import {
  formatContent,
  isPlanningEventContent,
  sizeLevelOf,
  splitContentIntoPages,
  type OutputContent,
  type SizeLevel,
} from './paginatedOutputUtils';

export type CopyTarget = 'page' | 'all';

export interface PaginatedOutputState {
  formattedContent: string;
  contentSize: number;
  sizeLevel: SizeLevel;
  isPlanningContent: boolean;
  totalPages: number;
  needsPagination: boolean;
  isLargeContent: boolean;
  displayContent: string;
  currentPage: number;
  showAll: boolean;
  copied: CopyTarget | null;
  /** Pagination controls are visible: several pages, paged view, not planning output. */
  showPager: boolean;
  /** Every page is on screen at once (and the content is not planning output). */
  showingAllPages: boolean;
  setCurrentPage: (page: number) => void;
  handlePageChange: (_event: React.ChangeEvent<unknown>, page: number) => void;
  handleCopy: (type: CopyTarget) => Promise<void>;
  handleShowAll: () => void;
  handleShowPaginated: () => void;
}

/** The copy buttons' state: which target was just copied, and the copy action. */
const useCopyFeedback = (formattedContent: string, displayContent: string) => {
  const [copied, setCopied] = useState<CopyTarget | null>(null);

  const handleCopy = useCallback(async (type: CopyTarget) => {
    const textToCopy = type === 'all' ? formattedContent : displayContent;
    try {
      await navigator.clipboard.writeText(textToCopy);
      setCopied(type);
      setTimeout(() => setCopied(null), 2000);
    } catch (err) {
      console.error('Failed to copy:', err);
    }
  }, [formattedContent, displayContent]);

  return { copied, handleCopy };
};

/** Which page is on screen, whether every page is, and the handlers that change it. */
const usePageView = (content: OutputContent) => {
  const [currentPage, setCurrentPage] = useState(1);
  const [showAll, setShowAll] = useState(false);

  // Handle page change
  const handlePageChange = useCallback((_event: React.ChangeEvent<unknown>, page: number) => {
    setCurrentPage(page);
    setShowAll(false);
  }, []);

  // Handle show all toggle
  const handleShowAll = useCallback(() => {
    setShowAll(true);
    setCurrentPage(1);
  }, []);

  // Handle show paginated
  const handleShowPaginated = useCallback(() => {
    setShowAll(false);
  }, []);

  // Reset pagination when content changes
  React.useEffect(() => {
    setCurrentPage(1);
    setShowAll(false);
  }, [content]);

  return { currentPage, setCurrentPage, showAll, handlePageChange, handleShowAll, handleShowPaginated };
};

/** State and handlers behind PaginatedOutput: formatting, pages, show-all and copy. */
export const usePaginatedOutput = (
  content: OutputContent,
  pageSize: number,
  eventType: string | undefined,
): PaginatedOutputState => {
  const view = usePageView(content);
  const { currentPage, showAll } = view;

  // Format and memoize the content
  const formattedContent = useMemo(() => formatContent(content), [content]);
  const contentSize = formattedContent.length;

  // Only apply planning formatting when the content matches planning output
  // patterns and the event type is not excluded (e.g., not an LLM request/response)
  const isPlanningContent = useMemo(
    () => isPlanningEventContent(formattedContent, eventType),
    [formattedContent, eventType]
  );

  // Split content into pages
  const pages = useMemo(
    () => splitContentIntoPages(formattedContent, pageSize),
    [formattedContent, pageSize]
  );

  const totalPages = pages.length;
  const needsPagination = totalPages > 1;
  const sizeLevel = sizeLevelOf(contentSize);

  // Get content to display
  const displayContent = useMemo(() => {
    if (showAll) return formattedContent;
    return pages[currentPage - 1] || '';
  }, [showAll, formattedContent, pages, currentPage]);

  const { copied, handleCopy } = useCopyFeedback(formattedContent, displayContent);

  return {
    ...view,
    formattedContent,
    contentSize,
    sizeLevel,
    isPlanningContent,
    totalPages,
    needsPagination,
    isLargeContent: sizeLevel !== 'normal',
    displayContent,
    copied,
    handleCopy,
    showPager: needsPagination && !showAll && !isPlanningContent,
    showingAllPages: showAll && needsPagination && !isPlanningContent,
  };
};
