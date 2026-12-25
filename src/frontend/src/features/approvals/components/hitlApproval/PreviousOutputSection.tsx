import React from 'react';
import {
  Box,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  IconButton,
  Typography,
} from '@mui/material';
import {
  Close as CloseIcon,
  Description as DescriptionIcon,
  Fullscreen as FullscreenIcon,
} from '@mui/icons-material';
import DownloadIcon from '@mui/icons-material/Download';
import { CrewOutputRenderer } from '../CrewOutputRenderer';
import { downloadStepOutput } from './hitlDownloads';

interface FullScreenOutputProps {
  open: boolean;
  onClose: () => void;
  output: string;
}

/** Full-screen view of the crew output */
const FullScreenOutput: React.FC<FullScreenOutputProps> = ({ open, onClose, output }) => (
  <Dialog
    open={open}
    onClose={onClose}
    fullScreen
  >
    <DialogTitle
      sx={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}
    >
      <Box display="flex" alignItems="center" gap={0.5}>
        <DescriptionIcon fontSize="small" />
        Previous Crew Output
      </Box>
      <IconButton
        onClick={onClose}
        aria-label="Close full screen"
      >
        <CloseIcon />
      </IconButton>
    </DialogTitle>
    <DialogContent dividers>
      <CrewOutputRenderer
        content={output}
        maxHeight="calc(100vh - 160px)"
      />
    </DialogContent>
    <DialogActions>
      <Button onClick={onClose}>Close</Button>
    </DialogActions>
  </Dialog>
);

interface PreviousOutputSectionProps {
  output: string;
  /** The memoized rendered body (UCMV viewer, Genie config editor, or raw output). */
  content: React.ReactNode;
  fullScreen: boolean;
  setFullScreen: (open: boolean) => void;
}

/** "Previous Crew Output": its download and full-screen controls, the body, and the full-screen view. */
const PreviousOutputSection: React.FC<PreviousOutputSectionProps> = ({ output, content, fullScreen, setFullScreen }) => (
  <Box mb={2}>
    <Box
      display="flex"
      alignItems="center"
      justifyContent="space-between"
      gap={0.5}
    >
      <Typography
        variant="body2"
        fontWeight="medium"
        display="flex"
        alignItems="center"
        gap={0.5}
      >
        <DescriptionIcon fontSize="small" />
        Previous Crew Output:
      </Typography>
      <Box display="flex" alignItems="center" gap={0.5}>
        <IconButton
          size="small"
          title="Download output"
          onClick={() => downloadStepOutput(output)}
        >
          <DownloadIcon fontSize="small" />
        </IconButton>
        <IconButton
          size="small"
          onClick={() => setFullScreen(true)}
          aria-label="View output full screen"
          title="View full screen"
        >
          <FullscreenIcon fontSize="small" />
        </IconButton>
      </Box>
    </Box>
    {content}

    <FullScreenOutput open={fullScreen} onClose={() => setFullScreen(false)} output={output} />
  </Box>
);

export default PreviousOutputSection;
