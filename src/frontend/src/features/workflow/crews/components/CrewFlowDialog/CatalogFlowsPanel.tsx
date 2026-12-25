import { Alert, Box, CircularProgress, Grid } from '@mui/material';
import TabPanel from './CatalogTabPanel';
import CatalogFlowCard from './CatalogFlowCard';
import type { CatalogController } from './hooks/useCatalogController';

/** The Flows tab: the sorted, searched grid of catalog flows. */
export default function CatalogFlowsPanel({ vm }: { vm: CatalogController }) {
  return (
    <TabPanel value={vm.tabValue} index={3}>
      {vm.loading ? (
        <Box sx={{ display: 'flex', justifyContent: 'center', p: 4 }}>
          <CircularProgress />
        </Box>
      ) : vm.flows.length === 0 ? (
        <Alert severity="info">
          No flows found. Describe a flow in Flow Builder, then save it to the catalog.
        </Alert>
      ) : (
        <Grid container spacing={2}>
          {[...vm.flows].sort(vm.sortCatalog)
            .filter(flow =>
              vm.searchQuery === '' ||
              flow.name.toLowerCase().includes(vm.searchQuery.toLowerCase())
            )
            .map((flow, index) => (
              <Grid item xs={12} sm={6} md={4} key={flow.id}>
                <CatalogFlowCard flow={flow} index={index} vm={vm} />
              </Grid>
            ))}
        </Grid>
      )}
    </TabPanel>
  );
}
