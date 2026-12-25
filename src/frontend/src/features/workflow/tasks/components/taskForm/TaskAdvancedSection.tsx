/**
 * The task's Advanced Configuration accordion.
 */
import React, { useRef, useState } from 'react';
import { Accordion, AccordionDetails, AccordionSummary, Typography } from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import type { Task } from '../../../../../api/workflow/TaskService';
import useStableResize from '../../../../../hooks/global/useStableResize';
import { TaskAdvancedConfig } from '../TaskAdvancedConfig';
import { advancedConfigFor, type AdvancedConfigValue } from './taskFormModel';

interface TaskAdvancedSectionProps {
  formData: Task;
  onConfigChange: (field: string, value: AdvancedConfigValue) => void;
  availableTasks: Task[];
}

export const TaskAdvancedSection: React.FC<TaskAdvancedSectionProps> = ({ formData, onConfigChange, availableTasks }) => {
  const [expandedAccordion, setExpandedAccordion] = useState<boolean>(false);
  const accordionRef = useRef<HTMLDivElement>(null);

  // Use our custom resize hook to safely handle resizes
  useStableResize(
    () => {
      // This callback is called in a debounced manner to prevent loops
      // You can add any additional layout adjustments here if needed
    },
    accordionRef,
    150 // Debounce time in ms
  );

  // Handle accordion expansion with debouncing to prevent ResizeObserver loops
  const handleAccordionChange = (_event: React.SyntheticEvent, isExpanded: boolean) => {
    setExpandedAccordion(isExpanded);
  };

  return (
    <Accordion
      expanded={expandedAccordion}
      onChange={handleAccordionChange}
      ref={accordionRef}
      TransitionProps={{
        unmountOnExit: false,
        timeout: { enter: 300, exit: 200 }
      }}
      sx={{
        '& .MuiAccordionDetails-root': {
          padding: 2
        }
      }}
    >
      <AccordionSummary expandIcon={<ExpandMoreIcon />}>
        <Typography>Advanced Configuration</Typography>
      </AccordionSummary>
      <AccordionDetails>
        <TaskAdvancedConfig
          advancedConfig={advancedConfigFor(formData)}
          onConfigChange={onConfigChange}
          availableTasks={availableTasks}
        />
      </AccordionDetails>
    </Accordion>
  );
};
