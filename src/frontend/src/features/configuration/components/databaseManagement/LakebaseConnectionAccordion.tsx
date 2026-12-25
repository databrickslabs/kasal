import { Accordion, AccordionDetails, AccordionSummary, Box, CircularProgress, FormControl, FormControlLabel, Radio, RadioGroup, Typography } from '@mui/material';
import { DataObject as DataObjectIcon, ExpandMore as ExpandMoreIcon } from '@mui/icons-material';
import { LakebaseSetupPanel } from './LakebaseSetupPanel';
import type { LakebaseBackendChoice } from './databaseManagementTypes';
import type { LakebaseConnection } from './useLakebaseConnection';
import type { LakebaseInstanceOptions } from './useLakebaseInstanceOptions';
import type { LakebaseSetup } from './useLakebaseSetup';
import type { useMigrationLogs } from './useMigrationLogs';

type MigrationLogs = ReturnType<typeof useMigrationLogs>;

interface LakebaseConnectionAccordionProps {
  connection: LakebaseConnection;
  instances: LakebaseInstanceOptions;
  setup: LakebaseSetup;
  logs: MigrationLogs;
}

/** The "Connection" accordion: choose the database backend and configure Lakebase. */
export function LakebaseConnectionAccordion({ connection, instances, setup, logs }: LakebaseConnectionAccordionProps) {
  return (
    <Accordion defaultExpanded disableGutters variant="outlined" sx={{ mt: 1.5, borderRadius: 2, '&:before': { display: 'none' } }}>
      <AccordionSummary expandIcon={<ExpandMoreIcon />}>
        <Box sx={{ display: 'flex', alignItems: 'center', gap: 1 }}>
          <DataObjectIcon fontSize="small" color="action" />
          <Typography fontWeight={600}>Connection</Typography>
          <Typography variant="caption" color="text.secondary">
            choose where Kasal stores data
          </Typography>
        </Box>
      </AccordionSummary>
      <AccordionDetails>
        <Box>
          {!connection.configLoaded ? (
            <Box sx={{ display: 'flex', alignItems: 'center', gap: 2, py: 4, justifyContent: 'center' }}>
              <CircularProgress size={24} />
              <Typography color="text.secondary">Loading configuration...</Typography>
            </Box>
          ) : (
          <>
          {/* Radio Button Selection - Same style as Memory Backend */}
          <FormControl component="fieldset" fullWidth sx={{ mb: 2 }}>
            <RadioGroup aria-label="Database backend" row sx={{ gap: 2 }}
              value={connection.backend}
              onChange={(e) => connection.selectBackend(e.target.value as LakebaseBackendChoice)}
            >
              <FormControlLabel
                value="disabled"
                control={<Radio />}
                label={
                  <Box>
                    <Typography variant="body1">Default database</Typography>
                    <Typography variant="caption" color="text.secondary">
                      SQLite or PostgreSQL
                    </Typography>
                  </Box>
                }
              />
              <FormControlLabel
                value="lakebase"
                control={<Radio />}
                label={
                  <Box>
                    <Typography variant="body1">Databricks Lakebase</Typography>
                    <Typography variant="caption" color="text.secondary">
                      Managed PostgreSQL in Databricks
                    </Typography>
                  </Box>
                }
              />
            </RadioGroup>
          </FormControl>

          {/* Lakebase Configuration - Only show when selected */}
          {connection.backend === 'lakebase' && (
            <LakebaseSetupPanel connection={connection} instances={instances} setup={setup} logs={logs} />
          )}
          </>
          )}
        </Box>
      </AccordionDetails>
    </Accordion>
  );
}
