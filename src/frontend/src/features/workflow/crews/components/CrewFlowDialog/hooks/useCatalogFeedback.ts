import { useState } from 'react';
import type { MouseEvent } from 'react';
import { CrewFeedbackService, type CrewFeedbackEntry } from '../../../../../../api/workflow/CrewService';

/** Thumbs counts for one crew. */
export interface FeedbackCount {
  up: number;
  down: number;
}

/** Thumbs feedback left from chat mode: per-crew counts + on-demand comments. */
export function useCatalogFeedback() {
  const [feedbackSummary, setFeedbackSummary] = useState<Record<string, FeedbackCount>>({});
  const [feedbackComments, setFeedbackComments] = useState<Record<string, CrewFeedbackEntry[]>>({});
  const [feedbackOpenFor, setFeedbackOpenFor] = useState<string | null>(null);

  const toggleFeedback = async (e: MouseEvent, crewId: string) => {
    e.stopPropagation();
    if (feedbackOpenFor === crewId) {
      setFeedbackOpenFor(null);
      return;
    }
    setFeedbackOpenFor(crewId);
    if (!feedbackComments[crewId]) {
      try {
        const entries = await CrewFeedbackService.getForCrew(crewId);
        setFeedbackComments((prev) => ({ ...prev, [crewId]: entries }));
      } catch {
        /* leave empty — counts still show */
      }
    }
  };

  return { feedbackSummary, setFeedbackSummary, feedbackComments, feedbackOpenFor, toggleFeedback };
}
