import React from 'react';
import {
  Box,
  Button,
  IconButton,
  Chip,
  Tooltip,
  Paper,
  Alert,
  Pagination,
  Divider,
} from '@mui/material';
import ContentCopyIcon from '@mui/icons-material/ContentCopy';
import FirstPageIcon from '@mui/icons-material/FirstPage';
import LastPageIcon from '@mui/icons-material/LastPage';
import WarningAmberIcon from '@mui/icons-material/WarningAmber';
import CheckIcon from '@mui/icons-material/Check';
import { markdownStyles } from './markdownStyles';
import { formatSize, type SizeLevel } from './paginatedOutputUtils';
import type { CopyTarget, PaginatedOutputState } from './usePaginatedOutput';

const SIZE_CHIP_COLOR: Record<SizeLevel, 'error' | 'warning' | 'default'> = {
  huge: 'error',
  large: 'warning',
  normal: 'default',
};

const SHOW_ALL_COLOR: Record<SizeLevel, 'error' | 'warning' | 'primary'> = {
  huge: 'error',
  large: 'warning',
  normal: 'primary',
};

const SHOW_ALL_TOOLTIP: Record<SizeLevel, string> = {
  huge: 'Warning: May cause performance issues with content over 1MB',
  large: 'Warning: May cause lag with large content',
  normal: 'Show all content without pagination',
};

const centeredRowSx = {
  display: 'flex',
  justifyContent: 'center',
  alignItems: 'center',
  gap: 1,
  py: 1,
};

/** Size chip plus the page / planning / showing-all chips. */
const StatusChips: React.FC<{ state: PaginatedOutputState }> = ({ state }) => (
  <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
    <Chip
      size="small"
      label={`Size: ${formatSize(state.contentSize)}`}
      variant="outlined"
      color={SIZE_CHIP_COLOR[state.sizeLevel]}
    />
    {state.showPager && (
      <Chip
        size="small"
        label={`Page ${state.currentPage} of ${state.totalPages}`}
        color="primary"
        variant="outlined"
      />
    )}
    {state.isPlanningContent && (
      <Chip
        size="small"
        label="Planning Summary"
        color="primary"
        variant="filled"
      />
    )}
    {state.showingAllPages && (
      <Chip
        size="small"
        label="Showing All"
        color="warning"
        icon={<WarningAmberIcon />}
      />
    )}
  </Box>
);

interface CopyButtonProps {
  target: CopyTarget;
  copied: CopyTarget | null;
  idleTooltip: string;
  idleColor: 'primary' | 'inherit';
  label: string;
  onCopy: (type: CopyTarget) => void;
}

const CopyButton: React.FC<CopyButtonProps> = ({ target, copied, idleTooltip, idleColor, label, onCopy }) => {
  const isCopied = copied === target;
  return (
    <Tooltip title={isCopied ? 'Copied!' : idleTooltip}>
      <Button
        size="small"
        startIcon={isCopied ? <CheckIcon /> : <ContentCopyIcon />}
        onClick={() => onCopy(target)}
        color={isCopied ? 'success' : idleColor}
        variant="text"
      >
        {label}
      </Button>
    </Tooltip>
  );
};

const CopyButtons: React.FC<{ state: PaginatedOutputState }> = ({ state }) => (
  <Box sx={{ display: 'flex', gap: 0.5 }}>
    <CopyButton
      target="page"
      copied={state.copied}
      idleTooltip="Copy current page"
      idleColor="primary"
      label="Copy Page"
      onCopy={state.handleCopy}
    />
    {state.needsPagination && (
      <CopyButton
        target="all"
        copied={state.copied}
        idleTooltip="Copy all content"
        idleColor="inherit"
        label="Copy All"
        onCopy={state.handleCopy}
      />
    )}
  </Box>
);

/** Size info and controls header */
export const OutputHeader: React.FC<{ state: PaginatedOutputState; showCopyButton: boolean }> = ({
  state,
  showCopyButton,
}) => (
  <Box
    sx={{
      display: 'flex',
      justifyContent: 'space-between',
      alignItems: 'center',
      flexWrap: 'wrap',
      gap: 1,
    }}
  >
    <StatusChips state={state} />
    {showCopyButton && <CopyButtons state={state} />}
  </Box>
);

/** Warning for large content shown while every page is on screen. */
export const LargeContentAlert: React.FC<{ state: PaginatedOutputState }> = ({ state }) => {
  const isHuge = state.sizeLevel === 'huge';
  return (
    <Alert
      severity={isHuge ? 'error' : 'warning'}
      icon={<WarningAmberIcon />}
      action={
        <Button color="inherit" size="small" onClick={state.handleShowPaginated}>
          Use Pagination
        </Button>
      }
    >
      {isHuge
        ? 'Displaying over 1MB of content may cause browser performance issues.'
        : 'Displaying large content. If you experience lag, switch to pagination.'}
    </Alert>
  );
};

interface JumpButtonProps {
  title: string;
  page: number;
  disabled: boolean;
  icon: React.ReactNode;
  onJump: (page: number) => void;
}

const JumpButton: React.FC<JumpButtonProps> = ({ title, page, disabled, icon, onJump }) => (
  <Tooltip title={title}>
    <span>
      <IconButton size="small" onClick={() => onJump(page)} disabled={disabled}>
        {icon}
      </IconButton>
    </span>
  </Tooltip>
);

/** Pagination controls above the content: first/last jumps and the show-all switch. */
export const TopPager: React.FC<{ state: PaginatedOutputState }> = ({ state }) => (
  <Box sx={centeredRowSx}>
    <JumpButton
      title="First page"
      page={1}
      disabled={state.currentPage === 1}
      icon={<FirstPageIcon />}
      onJump={state.setCurrentPage}
    />

    <Pagination
      count={state.totalPages}
      page={state.currentPage}
      onChange={state.handlePageChange}
      size="small"
      showFirstButton={false}
      showLastButton={false}
      siblingCount={1}
      boundaryCount={1}
    />

    <JumpButton
      title="Last page"
      page={state.totalPages}
      disabled={state.currentPage === state.totalPages}
      icon={<LastPageIcon />}
      onJump={state.setCurrentPage}
    />

    <Divider orientation="vertical" flexItem sx={{ mx: 1 }} />

    <Tooltip title={SHOW_ALL_TOOLTIP[state.sizeLevel]}>
      <Button
        size="small"
        variant="text"
        color={SHOW_ALL_COLOR[state.sizeLevel]}
        onClick={state.handleShowAll}
        startIcon={state.isLargeContent ? <WarningAmberIcon /> : undefined}
      >
        Show All
      </Button>
    </Tooltip>
  </Box>
);

/** Pagination controls below the content (for long content). */
export const BottomPager: React.FC<{ state: PaginatedOutputState }> = ({ state }) => (
  <Box sx={centeredRowSx}>
    <Pagination
      count={state.totalPages}
      page={state.currentPage}
      onChange={state.handlePageChange}
      size="small"
      siblingCount={1}
      boundaryCount={1}
    />
  </Box>
);

/** Button back to the paged view while every page is on screen. */
export const SwitchToPaginatedButton: React.FC<{ onClick: () => void }> = ({ onClick }) => (
  <Box sx={{ display: 'flex', justifyContent: 'center', pt: 1 }}>
    <Button size="small" variant="outlined" onClick={onClick} color="primary">
      Switch to Paginated View
    </Button>
  </Box>
);

interface OutputBodyProps {
  state: PaginatedOutputState;
  enableMarkdown: boolean;
  maxHeight: string;
  paperSx: Record<string, unknown>;
  children: React.ReactNode;
}

/** Content area */
export const OutputBody: React.FC<OutputBodyProps> = ({ state, enableMarkdown, maxHeight, paperSx, children }) => (
  <Paper
    sx={{
      p: 2,
      backgroundColor: (theme) =>
        theme.palette.mode === 'dark' ? 'grey.900' : 'grey.50',
      maxHeight: maxHeight,
      overflow: 'auto',
      ...(enableMarkdown && !state.isPlanningContent ? markdownStyles : {}),
      ...paperSx,
    }}
  >
    {children}
  </Paper>
);
