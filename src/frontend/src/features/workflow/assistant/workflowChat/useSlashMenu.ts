import { useCallback, useState, type KeyboardEvent, type RefObject } from 'react';
import { filterSlashCommands, type SlashCommand } from '../utils/chatHelpers';

/** The "/" command autocomplete under the composer. */
export function useSlashMenu(setInputValue: (value: string) => void, inputRef: RefObject<HTMLInputElement>) {
  const [showSlashMenu, setShowSlashMenu] = useState(false);
  const [slashMenuIndex, setSlashMenuIndex] = useState(0);
  const [slashFilteredCommands, setSlashFilteredCommands] = useState<SlashCommand[]>([]);

  const handleSlashSelect = useCallback((cmd: SlashCommand) => {
    setInputValue(cmd.command + ' ');
    setShowSlashMenu(false);
    setSlashMenuIndex(0);
    inputRef.current?.focus();
  }, [setInputValue, inputRef]);

  const handleInputChange = useCallback((value: string) => {
    setInputValue(value);
    if (value.startsWith('/')) {
      const filtered = filterSlashCommands(value);
      setSlashFilteredCommands(filtered);
      setShowSlashMenu(filtered.length > 0);
      setSlashMenuIndex(0);
    } else {
      setShowSlashMenu(false);
    }
  }, [setInputValue]);

  /** Handles the key when the open menu owns it; returns whether it did. */
  const handleSlashKey = (e: KeyboardEvent): boolean => {
    if (!showSlashMenu || slashFilteredCommands.length === 0) return false;
    const last = slashFilteredCommands.length - 1;
    if (e.key === 'ArrowUp') {
      e.preventDefault();
      setSlashMenuIndex(prev => (prev <= 0 ? last : prev - 1));
    } else if (e.key === 'ArrowDown') {
      e.preventDefault();
      setSlashMenuIndex(prev => (prev >= last ? 0 : prev + 1));
    } else if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      handleSlashSelect(slashFilteredCommands[slashMenuIndex]);
    } else if (e.key === 'Escape') {
      e.preventDefault();
      setShowSlashMenu(false);
    } else {
      return false;
    }
    return true;
  };

  return { showSlashMenu, slashMenuIndex, slashFilteredCommands, handleSlashSelect, handleInputChange, handleSlashKey };
}

export type SlashMenu = ReturnType<typeof useSlashMenu>;
