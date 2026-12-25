/**
 * AgentForm's dialogs: the full-size editors for its long text fields, and
 * the Best Practices guide.
 */
import React from 'react';
import { ExpandedTextDialog } from '../../../shared/entityForm/ExpandableTextField';
import AgentBestPractices from '../../../../help/best-practices/AgentBestPractices';
import { AGENT_TEXT_DIALOGS, type AgentSectionProps, type AgentTextField } from './agentFormModel';

interface AgentFormDialogsProps extends AgentSectionProps {
  isOpen: (field: AgentTextField) => boolean;
  onClose: (field: AgentTextField) => void;
  showBestPractices: boolean;
  onCloseBestPractices: () => void;
}

export const AgentFormDialogs: React.FC<AgentFormDialogsProps> = ({
  formData, onChange, isOpen, onClose, showBestPractices, onCloseBestPractices,
}) => (
  <>
    {AGENT_TEXT_DIALOGS.map(({ field, title }) => (
      <ExpandedTextDialog
        key={field}
        open={isOpen(field)}
        title={title}
        value={formData[field] || ''}
        onChange={(value) => onChange(field, value)}
        onClose={() => onClose(field)}
      />
    ))}

    {/* Best Practices Dialog */}
    <AgentBestPractices
      open={showBestPractices}
      onClose={onCloseBestPractices}
    />
  </>
);
