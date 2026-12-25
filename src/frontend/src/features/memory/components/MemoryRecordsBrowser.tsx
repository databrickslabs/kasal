/**
 * Memory Browser — explore what a teamspace remembers.
 *
 * Design goals:
 *  - Derive provenance from the scope path (/crew/{id}/agent/{role}) instead
 *    of expecting the agent to be in a dedicated column.
 *  - Collapse naming variants of the same concept (energy-markets ≡
 *    energy_markets ≡ "energy markets") behind a single normalised label so
 *    facet counts reflect reality.
 *  - Facet navigation: click a category chip anywhere to pin it to the
 *    filter set; click an agent row to narrow to that agent.
 *  - Two complementary views: a card stream ranked by importance + recency,
 *    and a category bubble map that surfaces what the crew thinks about
 *    most, weighted by how important those thoughts are.
 *
 * This file is wiring only. State and effects live in ./memoryRecordsBrowser
 * (useRecordsBrowser composes them); the dialog's sections are its components.
 */

import React from 'react';
import { Dialog } from '@mui/material';
import { type BrowserViewMode } from './memoryRecordsBrowser/recordsBrowserModel';
import { useRecordsBrowser } from './memoryRecordsBrowser/useRecordsBrowser';
import { RecordsBrowserHeader } from './memoryRecordsBrowser/RecordsBrowserHeader';
import { RecordsBrowserContent } from './memoryRecordsBrowser/RecordsBrowserContent';
import {
  DeleteRecordsDialog,
  FeedbackSnackbar,
} from './memoryRecordsBrowser/RecordsDialogs';

// Public import path kept stable for existing consumers of the record type.
export type { MemoryRecord } from './memoryData';

interface MemoryRecordsBrowserProps {
  open: boolean;
  onClose: () => void;
  /** Open scoped to a specific run (job_id) instead of defaulting to latest. */
  initialRunId?: string;
  /** Open directly on a given view (e.g. 'graph' from a ChatMode run). */
  initialView?: BrowserViewMode;
}

export const MemoryRecordsBrowser: React.FC<MemoryRecordsBrowserProps> = ({
  open,
  onClose,
  initialRunId,
  initialView,
}) => {
  const browser = useRecordsBrowser({ open, initialRunId, initialView });

  return (
    <Dialog open={open} onClose={onClose} maxWidth="lg" fullWidth>
      <RecordsBrowserHeader browser={browser} onClose={onClose} />
      <RecordsBrowserContent browser={browser} />
      <DeleteRecordsDialog browser={browser} />
      <FeedbackSnackbar browser={browser} />
    </Dialog>
  );
};

export default MemoryRecordsBrowser;
