import { useCallback, useEffect, useState } from 'react';
import { filterSlashCommands } from './composerConfig';

/** Sent messages, recalled with the arrow keys. `index` -1 means "not navigating". */
export function useCommandHistory() {
  const [entries, setEntries] = useState<string[]>([]);
  const [index, setIndex] = useState(-1);
  const record = useCallback((entry: string) => {
    setEntries((prev) => [...prev.slice(-50), entry]);
    setIndex(-1);
  }, []);
  const leave = useCallback(() => setIndex(-1), []);
  return { entries, index, setIndex, record, leave };
}

/**
 * The slash-command autocomplete: open while the text starts with "/" and some
 * command matches it, with the highlight reset to the first match on every
 * change.
 */
export function useSlashCommands(value: string) {
  const [open, setOpen] = useState(false);
  const [selectedIndex, setSelectedIndex] = useState(0);
  const commands = filterSlashCommands(value);
  useEffect(() => {
    if (value.startsWith('/')) {
      setOpen(commands.length > 0);
      setSelectedIndex(0);
    } else {
      setOpen(false);
    }
  }, [value, commands.length]);
  return { open, setOpen, selectedIndex, setSelectedIndex, commands };
}
