

/** The activity step this renders is labelled exactly "Reasoning". */
export function matchesReasoning(_detail: string, label?: string): boolean {
  return (label || '').trim().toLowerCase() === 'reasoning';
}
