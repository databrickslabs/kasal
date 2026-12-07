/**
 * DashboardCoverageDownload — offers the Databricks Dashboard Creator's coverage
 * report (`coverage_report`, markdown: status per page, per visual, bookmarks,
 * drill-through, screenshot differences) as a file, next to the dashboard's
 * CI/CD download.
 *
 * The metric view generator writes its migration report before a dashboard
 * exists and the Dashboard Creator is never handed that report, so the coverage
 * is its own deliverable. Renders nothing for any other result.
 */
import React, { useCallback, useMemo } from 'react';
import { Button, Tooltip } from '@mui/material';
import DescriptionIcon from '@mui/icons-material/Description';
import { coverageFileName, findDashboardCoverage, type DashboardCoverage } from './dashboardCoverage';

const DashboardCoverageDownload: React.FC<{ result: unknown }> = ({ result }) => {
  const reports = useMemo(() => findDashboardCoverage(result), [result]);

  const download = useCallback((report: DashboardCoverage) => {
    const blob = new Blob([report.markdown], { type: 'text/markdown;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = coverageFileName(report.name);
    a.click();
    URL.revokeObjectURL(url);
  }, []);

  return (
    <>
      {reports.map((report) => (
        <Tooltip
          key={report.name}
          title="Download the dashboard rebuild coverage: status per page and per visual, bookmarks, drill-through"
        >
          <Button
            onClick={() => download(report)}
            variant="outlined"
            startIcon={<DescriptionIcon />}
            sx={{ borderRadius: '8px', textTransform: 'none', fontWeight: 500 }}
          >
            Dashboard coverage report
          </Button>
        </Tooltip>
      ))}
    </>
  );
};

export default DashboardCoverageDownload;
