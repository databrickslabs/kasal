/**
 * The card the agent and task forms are laid out in: a title bar with the
 * Best Practices button, a scrolling body and a pinned footer for the buttons.
 */
import React from 'react';
import { Box, Button, Card, Divider, Typography } from '@mui/material';
import HelpOutlineIcon from '@mui/icons-material/HelpOutline';

const CARD_SX = {
  display: 'flex',
  flexDirection: 'column',
  height: '70vh',
  position: 'relative',
  overflow: 'hidden',
} as const;

const FOOTER_SX = {
  display: 'flex',
  gap: 2,
  justifyContent: 'flex-end',
  p: 2,
  backgroundColor: 'white',
  borderTop: '1px solid rgba(0, 0, 0, 0.12)',
  position: 'static',
  width: '100%',
  zIndex: 1100,
} as const;

const bodySx = (isCreateMode?: boolean) => ({
  flex: '1 1 auto',
  overflow: 'auto',
  px: 3,
  pb: 2,
  pt: isCreateMode ? 3 : 0,
  height: isCreateMode ? 'calc(90vh - 120px)' : 'calc(90vh - 170px)',
});

interface EntityFormHeaderProps {
  /** Omitted when the host shows its own title. */
  title?: string;
  onShowBestPractices: () => void;
}

export const EntityFormHeader: React.FC<EntityFormHeaderProps> = ({ title, onShowBestPractices }) => (
  <Box sx={{ p: 3, pb: 2 }}>
    <Box sx={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', mb: 3 }}>
      {title && (
        <Typography variant="h6">
          {title}
        </Typography>
      )}
      <Button
        startIcon={<HelpOutlineIcon />}
        onClick={onShowBestPractices}
        variant="outlined"
        size="small"
        sx={{ ml: 2 }}
      >
        Best Practices
      </Button>
    </Box>
    <Divider />
  </Box>
);

interface EntityFormFrameProps {
  /** The create wizard has its own title, so the header is left out there. */
  isCreateMode?: boolean;
  header: React.ReactNode;
  footer: React.ReactNode;
  children: React.ReactNode;
}

export const EntityFormFrame: React.FC<EntityFormFrameProps> = ({ isCreateMode, header, footer, children }) => (
  <Card sx={CARD_SX}>
    {!isCreateMode && header}
    <Box sx={bodySx(isCreateMode)}>
      {children}
    </Box>
    <Box sx={FOOTER_SX}>
      {footer}
    </Box>
  </Card>
);
