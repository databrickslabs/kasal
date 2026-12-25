import React from 'react';
import {
  Dialog,
  DialogTitle,
  DialogContent,
  DialogActions,
  Button,
  Box,
  Typography,
  CircularProgress,
  Alert,
  IconButton,
  Tooltip,
} from '@mui/material';
import RefreshIcon from '@mui/icons-material/Refresh';
import DownloadIcon from '@mui/icons-material/Download';
import { ShowLogsProps } from '../../../types/common';
import { useTranslation } from 'react-i18next';
import { renderLogEntries } from './ShowLogs/logEntries';
import { downloadLogsAsText } from './ShowLogs/logExport';
import { useShowLogs } from './ShowLogs/useShowLogs';

const ShowLogs: React.FC<ShowLogsProps> = ({
  open,
  onClose,
  logs,
  jobId,
  isConnecting,
  connectionError,
}) => {
  const { t } = useTranslation();
  const {
    processedLogs,
    isLoadingMore,
    isRefreshing,
    autoScroll,
    scrollContainerRef,
    handleScroll,
    handleRefresh,
  } = useShowLogs(logs, jobId);

  const handleDownload = () => downloadLogsAsText(processedLogs, jobId);

  return (
    <Dialog
      open={open}
      onClose={onClose}
      maxWidth="lg"
      fullWidth
      PaperProps={{
        sx: { height: '80vh' }
      }}
    >
      <DialogTitle>
        <Box display="flex" justifyContent="space-between" alignItems="center">
          <Typography>{t('logs.executionLogs.title')}</Typography>
          <Box>
            <Tooltip title={autoScroll ? t('logs.executionLogs.autoScrollOn') : t('logs.executionLogs.autoScrollOff')}>
              <Typography variant="caption" sx={{ mr: 2, color: autoScroll ? 'success.main' : 'text.secondary' }}>
                {autoScroll ? t('logs.executionLogs.autoScrollOn') : t('logs.executionLogs.autoScrollOff')}
              </Typography>
            </Tooltip>
            <Tooltip title={t('logs.executionLogs.downloadLogs')}>
              <IconButton
                onClick={handleDownload}
                disabled={processedLogs.length === 0}
              >
                <DownloadIcon />
              </IconButton>
            </Tooltip>
            <Tooltip title={t('logs.executionLogs.refreshLogs')}>
              <IconButton
                onClick={handleRefresh}
                disabled={isRefreshing}
              >
                <RefreshIcon />
              </IconButton>
            </Tooltip>
          </Box>
        </Box>
      </DialogTitle>

      <DialogContent>
        {isConnecting && (
          <Box display="flex" justifyContent="center" mb={2}>
            <CircularProgress size={20} />
            <Typography variant="body2" ml={1}>
              {t('logs.executionLogs.connecting')}
            </Typography>
          </Box>
        )}

        {connectionError && (
          <Alert severity="error" sx={{ mb: 2 }}>
            {t('logs.executionLogs.connectionError')}
          </Alert>
        )}

        {isLoadingMore && (
          <Box display="flex" justifyContent="center" mt={2}>
            <CircularProgress size={20} />
          </Box>
        )}

        <Box
          ref={scrollContainerRef}
          onScroll={handleScroll}
          sx={{
            height: 'calc(100% - 20px)',
            overflowY: 'auto',
            bgcolor: '#21252b',
            p: 2,
            borderRadius: 1,
            fontFamily: 'monospace',
            fontSize: '0.875rem',
            whiteSpace: 'pre-wrap',
            wordBreak: 'break-word'
          }}
        >
          {renderLogEntries(processedLogs)}
        </Box>
      </DialogContent>

      <DialogActions>
        <Button onClick={onClose}>{t('common.close')}</Button>
      </DialogActions>
    </Dialog>
  );
};

export default ShowLogs;
