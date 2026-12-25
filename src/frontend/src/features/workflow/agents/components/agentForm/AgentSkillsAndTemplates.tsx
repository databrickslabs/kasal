/**
 * The agent's Skills and its prompt Templates, each in an accordion.
 */
import React from 'react';
import { Accordion, AccordionDetails, AccordionSummary, Box, Button, Typography } from '@mui/material';
import ExpandMoreIcon from '@mui/icons-material/ExpandMore';
import SkillSelector from '../../../../tools/components/configuration/SkillSelector';
import { ExpandableTextField } from '../../../shared/entityForm/ExpandableTextField';
import type { AgentSectionProps, AgentTextField } from './agentFormModel';

/**
 * Skills — procedural know-how the agent can load on demand.
 * Its own section rather than buried in Execution Settings: a
 * skill changes HOW the agent works, which is the same kind of
 * decision as its backstory, not a tuning knob.
 */
export const AgentSkillsSection: React.FC<AgentSectionProps> = ({ formData, onChange }) => (
  <Accordion>
    <AccordionSummary expandIcon={<ExpandMoreIcon />}>
      <Typography>Skills</Typography>
    </AccordionSummary>
    <AccordionDetails>
      <SkillSelector
        value={formData.skills || []}
        onChange={(names) => onChange('skills', names)}
      />
    </AccordionDetails>
  </Accordion>
);

type TemplateField = Extract<AgentTextField, 'system_template' | 'prompt_template' | 'response_template'>;

const TEMPLATE_FIELDS: ReadonlyArray<{ field: TemplateField; label: string; expandTitle: string; caption: string }> = [
  {
    field: 'system_template',
    label: 'System Template',
    expandTitle: 'Expand system template',
    caption: "Defines the agent's core identity and fundamental instructions. Controls how the agent understands its {role}, {goal}, and {backstory}. Use this to establish expertise boundaries, ethical guidelines, and overall behavior patterns.",
  },
  {
    field: 'prompt_template',
    label: 'Prompt Template',
    expandTitle: 'Expand prompt template',
    caption: 'Structures how tasks are presented to the agent. Controls the format and flow of task instructions. Include placeholders for dynamic content like {input}, {context}, and task-specific variables to ensure consistent task processing.',
  },
  {
    field: 'response_template',
    label: 'Response Template',
    expandTitle: 'Expand response template',
    caption: 'Guides how the agent formats its responses and output structure. Enforces consistency in deliverables by defining sections like THOUGHTS, ACTION, and RESULT. Use this to ensure structured, actionable, and predictable agent outputs.',
  },
];

interface AgentTemplatesSectionProps extends AgentSectionProps {
  onExpand: (field: AgentTextField) => void;
  onGenerate: () => void;
  canGenerate: boolean;
  isGenerating: boolean;
}

export const AgentTemplatesSection: React.FC<AgentTemplatesSectionProps> = ({
  formData, onChange, onExpand, onGenerate, canGenerate, isGenerating,
}) => (
  <Accordion>
    <AccordionSummary expandIcon={<ExpandMoreIcon />}>
      <Typography>Templates</Typography>
    </AccordionSummary>
    <AccordionDetails>
      <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
        <Box sx={{ display: 'flex', justifyContent: 'flex-end', mb: 2 }}>
          <Button
            variant="contained"
            onClick={onGenerate}
            disabled={!canGenerate || isGenerating}
          >
            {isGenerating ? 'Generating...' : 'Generate Templates'}
          </Button>
        </Box>
        {TEMPLATE_FIELDS.map(({ field, label, expandTitle, caption }) => (
          <React.Fragment key={field}>
            <ExpandableTextField
              label={label}
              value={formData[field] || ''}
              onChange={(value) => onChange(field, value)}
              rows={4}
              onExpand={() => onExpand(field)}
              expandTitle={expandTitle}
            />
            <Typography variant="caption" color="text.secondary" sx={{ mt: 0.5, mb: 1 }}>
              {caption}
            </Typography>
          </React.Fragment>
        ))}
      </Box>
    </AccordionDetails>
  </Accordion>
);
