import React from 'react';
import { Box, Typography, Tooltip } from '@mui/material';
import { Theme } from '@mui/material/styles';
import { Bot } from 'lucide-react';
import CodeIcon from '@mui/icons-material/Code';
// Brain = what the agent remembers, ModelTraining = which model it runs on.
// Both used to be the RAM-chip Memory icon, which made the LLM badge and the
// memory indicator indistinguishable on the node.
import MemoryIcon from '@mui/icons-material/Psychology';
import ModelIcon from '@mui/icons-material/ModelTraining';
import { kasalNodePalette } from '../../../../../theme/kasalSurfaces';
import { getDefaultModel } from '../../../../../config/defaultModel';
import { memoryTooltip, type AgentNodeData } from './agentNodeModel';

const agentPalette = (theme: Theme) => kasalNodePalette(theme.palette.mode === 'dark', 'agent');

/** The "Agent" badge and the agent's name, clamped to two lines. */
export const AgentNodeHeading: React.FC<{ label: string }> = ({ label }) => (
  <>
    <Box sx={{ display: 'flex', alignItems: 'center', gap: 1, width: '184px', mb: 1.25 }}>
      <Box sx={{ width: 30, height: 30, borderRadius: '10px', display: 'flex', alignItems: 'center', justifyContent: 'center', bgcolor: (theme: Theme) => agentPalette(theme).badge, color: (theme: Theme) => agentPalette(theme).accent }}>
        <Bot size={18} strokeWidth={1.6} />
      </Box>
      <Typography sx={{ fontSize: 11, fontWeight: 600, color: (theme: Theme) => agentPalette(theme).accent }}>Agent</Typography>
    </Box>
    <Typography variant="body2" sx={{
      fontWeight: 650, fontSize: 14, lineHeight: 1.4,
      textAlign: 'left', width: '184px',
      color: 'text.primary',
      maxWidth: '184px',
      flexShrink: 0,
      overflow: 'hidden',
      textOverflow: 'ellipsis',
      display: '-webkit-box',
      WebkitLineClamp: 2,
      WebkitBoxOrient: 'vertical',
      wordBreak: 'break-word',
    }}>
      {label}
    </Typography>
  </>
);

/** The model the agent runs on; clicking it opens the quick model picker. */
export const AgentLlmBadge: React.FC<{ llm?: string; onClick: (event: React.MouseEvent) => void }> = ({ llm, onClick }) => (
  <Box
    onClick={onClick}
    sx={{
      background: (theme: Theme) => agentPalette(theme).chip,
      borderRadius: '8px', padding: '5px 8px',
      display: 'flex', alignItems: 'center', justifyContent: 'flex-start',
      mt: 1, mb: 0.25, width: '184px', boxSizing: 'border-box',
      transition: 'background 180ms ease', cursor: 'pointer',
      '&:hover': { background: (theme: Theme) => agentPalette(theme).badge },
    }}
  >
    <ModelIcon sx={{
      fontSize: '0.7rem',
      mr: 0.25,
      color: (theme: Theme) => theme.palette.primary.main,
      opacity: 0.8
    }} />
    <Typography variant="caption" sx={{
      color: (theme: Theme) => theme.palette.primary.main,
      fontSize: '0.7rem',
      fontWeight: 500,
      textAlign: 'center',
      maxWidth: '154px',
      overflow: 'hidden',
      textOverflow: 'ellipsis',
      whiteSpace: 'nowrap',
    }}>
      {llm || getDefaultModel()}
    </Typography>
  </Box>
);

const CapabilityBadge: React.FC<{ title: string; icon: React.ReactNode; text: string }> = ({ title, icon, text }) => (
  <Tooltip title={title} disableInteractive placement="top">
    <Box sx={{ display: 'flex', alignItems: 'center', gap: 0.5, color: 'text.secondary' }}>{icon}<Typography sx={{ fontSize: 10 }}>{text}</Typography></Box>
  </Tooltip>
);

/** Code execution and memory indicators. */
export const AgentCapabilityBadges: React.FC<{ data: AgentNodeData }> = ({ data }) => (
  <Box sx={{ display: 'flex', gap: 1, mt: 1, width: '184px' }}>
    {data.allow_code_execution && (
      <CapabilityBadge title="Code Execution Enabled" icon={<CodeIcon sx={{ fontSize: 14 }} />} text="Code" />
    )}
    {data.memory && (
      <CapabilityBadge title={memoryTooltip(data.embedder_config)} icon={<MemoryIcon sx={{ fontSize: 14 }} />} text="Memory" />
    )}
  </Box>
);
