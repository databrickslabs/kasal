/**
 * Genie Space Generator Configuration Selector Component
 *
 * Provides configuration UI for the Genie Space Generator Tool (92).
 * Configures the Genie space title, catalog/schema, warehouse, tables,
 * instructions, join specs, sample questions, and SQL snippets.
 */

import React from 'react';
import { Box } from '@mui/material';
import type { GenieSpaceConfig } from './genieSpace/genieSpaceModel';
import { useGenieConnection, useGenieJsonLoader, useGenieLists } from './genieSpace/useGenieSpaceState';
import {
  GenieCatalogSchemaSection,
  GenieConnectionSection,
  GenieIdentitySection,
  GenieInstructionsSection,
  GenieTablesSection,
  GenieToolInfo,
} from './genieSpace/GenieSpaceSections';
import { GenieJsonLoadSection } from './genieSpace/GenieJsonLoadSection';
import {
  GenieExampleQueriesSection,
  GenieJoinSpecsSection,
  GenieSqlSnippetsSection,
} from './genieSpace/GenieSpaceListSections';

export type { GenieSpaceConfig } from './genieSpace/genieSpaceModel';

interface GenieSpaceConfigSelectorProps {
  value: GenieSpaceConfig;
  onChange: (config: GenieSpaceConfig) => void;
  disabled?: boolean;
}

export const GenieSpaceConfigSelector: React.FC<GenieSpaceConfigSelectorProps> = ({
  value = {},
  onChange,
  disabled = false,
}) => {
  const connection = useGenieConnection(value, onChange);
  const lists = useGenieLists(value, onChange);
  const loader = useGenieJsonLoader(value, onChange, lists);

  const handleField = (field: keyof GenieSpaceConfig, fieldValue: string) => {
    onChange({ ...value, [field]: fieldValue });
  };
  const fields = { value, onField: handleField, disabled };

  return (
    <Box sx={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
      {/* ── ① Connection ── */}
      <GenieConnectionSection connection={connection} {...fields} />
      {/* ── ② Space Identity ── */}
      <GenieIdentitySection {...fields} />
      {/* ── ③ Catalog & Schema ── */}
      <GenieCatalogSchemaSection connection={connection} {...fields} />
      {/* ── ④ Load Config from JSON ── */}
      <GenieJsonLoadSection loader={loader} disabled={disabled} />
      {/* ── ⑤ Tables ── */}
      <GenieTablesSection {...fields} />
      {/* ── ⑥ Instructions & Questions ── */}
      <GenieInstructionsSection {...fields} />
      {/* ── ⑦ Join Specs ── */}
      <GenieJoinSpecsSection lists={lists} disabled={disabled} />
      {/* ── ⑧ SQL Snippets ── */}
      <GenieSqlSnippetsSection lists={lists} disabled={disabled} />
      {/* ── ⑨ Example Queries ── */}
      <GenieExampleQueriesSection lists={lists} disabled={disabled} />
      {/* Info */}
      <GenieToolInfo />
    </Box>
  );
};
