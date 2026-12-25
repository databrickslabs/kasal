import React from 'react';
import { Box, Typography } from '@mui/material';
import type { GenerationResult } from './generationResult';

type CrewPlan = Extract<GenerationResult, { kind: 'crew' }>['crew'];

const cardSx = { bgcolor: 'background.paper', p: 2, borderRadius: 1 } as const;

const GeneratedCard: React.FC<{ intro: string; children: React.ReactNode }> = ({ intro, children }) => (
  <Box>
    <Typography variant="body1" sx={{ mb: 1 }}>
      {intro}
    </Typography>
    <Box sx={cardSx}>{children}</Box>
  </Box>
);

const NamedList: React.FC<{ title: string; items: Array<{ name: string }>; last?: boolean }> = ({ title, items, last }) => (
  <Box sx={last ? undefined : { mb: 2 }}>
    <Typography variant="subtitle1" sx={{ fontWeight: 'bold', mb: 1 }}>
      {title}
    </Typography>
    {items.map((item, idx) => (
      <Typography key={idx} variant="body2" sx={{ ml: 2 }}>
        • {item.name}
      </Typography>
    ))}
  </Box>
);

const CrewPlanBody: React.FC<{ crew: CrewPlan }> = ({ crew }) => (
  <>
    {crew.agents && crew.agents.length > 0 && <NamedList title="Agents:" items={crew.agents} />}
    {crew.tasks && crew.tasks.length > 0 && <NamedList title="Tasks:" items={crew.tasks} last />}
  </>
);

/** The card an assistant message shows for the agent, task or crew it generated. */
export const GenerationResultCard: React.FC<{ result: GenerationResult }> = ({ result }) => {
  if (result.kind === 'agent') {
    return (
      <GeneratedCard intro={"I've created an agent for you:"}>
        <Typography variant="h6" sx={{ mb: 1 }}>{result.agent.name}</Typography>
        <Typography variant="body2" color="text.secondary">
          Role: {result.agent.role}
        </Typography>
      </GeneratedCard>
    );
  }
  if (result.kind === 'task') {
    return (
      <GeneratedCard intro={"I've created a task for you:"}>
        <Typography variant="h6" sx={{ mb: 1 }}>{result.task.name}</Typography>
        <Typography variant="body2" color="text.secondary">
          {result.task.description}
        </Typography>
      </GeneratedCard>
    );
  }
  return (
    <GeneratedCard intro={"I've created a complete plan for you:"}>
      <CrewPlanBody crew={result.crew} />
    </GeneratedCard>
  );
};
