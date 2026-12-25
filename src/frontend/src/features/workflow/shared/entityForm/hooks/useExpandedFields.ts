/**
 * Which of a form's long text fields is open in its full-size editor dialog.
 */
import { useCallback, useState } from 'react';

export const useExpandedFields = <K extends string>() => {
  const [expanded, setExpanded] = useState<Partial<Record<K, boolean>>>({});

  const openField = useCallback((field: K) => {
    setExpanded(prev => ({ ...prev, [field]: true }));
  }, []);

  const closeField = useCallback((field: K) => {
    setExpanded(prev => ({ ...prev, [field]: false }));
  }, []);

  const isOpen = (field: K): boolean => Boolean(expanded[field]);

  return { isOpen, openField, closeField };
};
