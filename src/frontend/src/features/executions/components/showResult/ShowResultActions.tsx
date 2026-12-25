import React from 'react';
import { Button, DialogActions, Tooltip } from '@mui/material';
import FolderOpenIcon from '@mui/icons-material/FolderOpen';
import DownloadForOfflineIcon from '@mui/icons-material/DownloadForOffline';
import DashboardCoverageDownload from '../DashboardCoverageDownload';
import type { ResultValue } from '../../../../types/execution/result';
import { CicdArtifact } from './cicdArtifacts';
import { DatabricksVolumeInfo, openDatabricksVolume } from './databricksVolume';

interface ShowResultActionsProps {
  result: Record<string, ResultValue>;
  volumeInfo: DatabricksVolumeInfo | null;
  cicdArtifacts: CicdArtifact[];
  isCicdDownloading: boolean;
  onDownloadCicd: (artifact: CicdArtifact) => void;
  onClose: () => void;
}

/** Dialog footer: volume link, dashboard and CI/CD downloads, and Close. */
export function ShowResultActions({
  result,
  volumeInfo,
  cicdArtifacts,
  isCicdDownloading,
  onDownloadCicd,
  onClose,
}: ShowResultActionsProps) {
  return (
    <DialogActions sx={{ px: 3, py: 2, gap: 1 }}>
      {/* Config Editor button removed — config editing is now exclusively via HITL flow */}
      {volumeInfo && (
        <Tooltip title="Open Databricks Volume Location">
          <Button
            onClick={() => openDatabricksVolume(volumeInfo)}
            variant="outlined"
            startIcon={<FolderOpenIcon />}
            sx={{
              borderRadius: '8px',
              textTransform: 'none',
              fontWeight: 500,
              borderColor: '#FF5722',
              color: '#FF5722',
              '&:hover': {
                borderColor: '#F4511E',
                backgroundColor: 'rgba(255, 87, 34, 0.04)',
              },
            }}
          >
            Open in Databricks Volume
          </Button>
        </Tooltip>
      )}
      <DashboardCoverageDownload result={result} />
      {cicdArtifacts.map((artifact, idx) => (
        <Tooltip
          key={idx}
          title={`Download CI/CD YAML bundle — version-control and redeploy this ${artifact.type === 'genie_space' ? 'Genie Space' : 'Lakeflow Dashboard'} from YAML`}
        >
          <Button
            onClick={() => onDownloadCicd(artifact)}
            disabled={isCicdDownloading}
            variant="outlined"
            startIcon={<DownloadForOfflineIcon />}
            sx={{
              borderRadius: '8px',
              textTransform: 'none',
              fontWeight: 500,
              borderColor: '#7B1FA2',
              color: '#7B1FA2',
              '&:hover': {
                borderColor: '#6A1B9A',
                backgroundColor: 'rgba(123, 31, 162, 0.04)',
              },
              '&:disabled': {
                opacity: 0.6,
              },
            }}
          >
            {artifact.type === 'genie_space' ? 'Genie Space YAML' : 'Dashboard YAML'}
          </Button>
        </Tooltip>
      ))}
      <Button
        onClick={onClose}
        variant="contained"
        color="primary"
        sx={{
          borderRadius: 1.5,
          textTransform: 'none',
          px: 3,
          py: 1,
          fontWeight: 600
        }}
      >
        Close
      </Button>
    </DialogActions>
  );
}
