

export const MEMORY_MODES: { id: MemoryModeId; label: string; hint: string }[] = [
  { id: 'workspace', label: 'Teamspace memory', hint: 'Recall context across the whole teamspace' },
  { id: 'session', label: 'Session memory', hint: "Recall only this chat's history — no teamspace memory" },
];

export type MemoryModeId = 'workspace' | 'session';
