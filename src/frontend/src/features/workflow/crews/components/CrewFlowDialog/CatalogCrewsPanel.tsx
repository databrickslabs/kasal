import { Alert, Box, CircularProgress, Grid, Typography } from '@mui/material';
import TabPanel from './CatalogTabPanel';
import CatalogCrewCard from './CatalogCrewCard';
import { isCrewActuallyFlow } from './catalogCardUtils';
import type { CatalogController } from './hooks/useCatalogController';

/** The Crews tab: the sorted, searched grid of catalog crews. */
export default function CatalogCrewsPanel({ vm, showOnlyTab }: { vm: CatalogController; showOnlyTab?: number }) {
  return (
    <TabPanel value={vm.tabValue} index={0}>
      {showOnlyTab === undefined && (
        <Typography variant="body2" color="text.secondary" sx={{ mb: 2 }}>Choose a crew to open it in a new session.</Typography>
      )}
      {vm.loading ? (
        <Box sx={{ display: 'flex', justifyContent: 'center', p: 4 }}>
          <CircularProgress />
        </Box>
      ) : vm.crews.length === 0 ? (
        <Alert severity="info">
          No crews found. Describe a plan in Agent Builder, then save it to the catalog.
        </Alert>
      ) : (
        <Grid container spacing={2}>
          {[...vm.crews].sort(vm.sortCatalog)
            .filter(crew => {
              // Filter out flows if CrewAI flow is disabled
              if (!vm.kasalFlowEnabled && isCrewActuallyFlow(crew)) {
                return false;
              }

              // Apply search filter
              if (vm.searchQuery) {
                return crew.name.toLowerCase().includes(vm.searchQuery.toLowerCase());
              }

              return true;
            })
            .map((crew, index) => (
              <Grid item xs={12} sm={6} md={4} key={crew.id}>
                <CatalogCrewCard crew={crew} index={index} vm={vm} />
              </Grid>
            ))}
        </Grid>
      )}
    </TabPanel>
  );
}
