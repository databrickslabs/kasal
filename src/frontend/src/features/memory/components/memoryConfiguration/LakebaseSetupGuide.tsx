import React from 'react';
import { Alert, Box, Typography } from '@mui/material';

/** Prerequisites for connecting an App's service principal to Lakebase. */
export const LakebaseSetupGuide: React.FC = () => (
  <Alert severity="warning" sx={{ '& .MuiAlert-message': { width: '100%' } }}>
    <Typography variant="subtitle2" sx={{ mb: 0.5 }}>Databricks App Setup</Typography>
    <Typography variant="body2" sx={{ mb: 0.5 }}>
      Before connecting, complete these steps so your App&apos;s service principal can
      authenticate to and use Lakebase:
    </Typography>
    <Box component="ol" sx={{ m: 0, pl: 2.5, '& li': { mb: 0.5 } }}>
      <Typography component="li" variant="body2">
        <strong>Add the Lakebase instance as a Database resource to your App</strong> in the
        Databricks UI (App → <em>Edit</em> → <em>Resources</em> → <em>Add resource</em> →{' '}
        <em>Database</em>) with permission <em>&quot;Can connect and create&quot;</em>.
        This is <strong>required</strong>: it automatically creates a linked PostgreSQL role
        for the service principal. Without it you will get{' '}
        <em>&quot;password authentication failed&quot;</em>, because a plain Postgres role is
        not bound to the App&apos;s Databricks identity.
      </Typography>
      <Typography component="li" variant="body2">
        Enable the <strong>pgvector</strong> extension <strong>once</strong> as the instance owner
        (the App&apos;s service principal cannot create it — that requires superuser):
        <Box
          component="code"
          sx={{
            display: 'block',
            mt: 0.5,
            p: 1,
            bgcolor: 'action.hover',
            borderRadius: 1,
            fontFamily: 'monospace',
            fontSize: '0.8rem',
          }}
        >
          CREATE EXTENSION IF NOT EXISTS vector;
        </Box>
      </Typography>
    </Box>
    <Typography variant="caption" color="text.secondary" sx={{ mt: 0.5, display: 'block' }}>
      See{' '}
      <a
        href="https://docs.databricks.com/en/dev-tools/databricks-apps/lakebase.html"
        target="_blank"
        rel="noopener noreferrer"
        style={{ color: 'inherit' }}
      >
        Databricks Lakebase App docs
      </a>
      {' '}for details.
    </Typography>
  </Alert>
);
