/**
 * State of the add/edit MCP server dialog: the draft server, the stored key it
 * started with, and the result of the last connection test.
 */

import React, { useEffect, useState } from 'react';
import type { SelectChangeEvent } from '@mui/material';

import type { MCPServerConfig } from '../../../../../types/config/mcp';
import { MCPService } from '../../../../../api/tools/MCPService';
import { type ConnectionTestResult, UNTESTED_CONNECTION, savePayload } from './mcpConfigModel';

type Setter<T> = React.Dispatch<React.SetStateAction<T>>;

/** Runs the connection test for the draft server and records its outcome. */
async function runConnectionTest(
  server: MCPServerConfig,
  setTesting: Setter<boolean>,
  setResult: Setter<ConnectionTestResult>,
): Promise<void> {
  setTesting(true);
  setResult({ tested: false, success: false, message: '' });

  try {
    const mcpService = MCPService.getInstance();
    const result = await mcpService.testConnection(server);
    setResult({
      tested: true,
      success: result.success,
      message: result.message
    });
  } catch (error) {
    setResult({
      tested: true,
      success: false,
      message: error instanceof Error ? error.message : 'Connection test failed'
    });
  } finally {
    setTesting(false);
  }
}

export interface ServerEditDialogState {
  editedServer: MCPServerConfig | null;
  testingConnection: boolean;
  connectionTestResult: ConnectionTestResult;
  handleTextChange: (field: keyof MCPServerConfig) => (event: React.ChangeEvent<HTMLInputElement>) => void;
  handleSelectChange: (field: keyof MCPServerConfig) => (event: SelectChangeEvent<string>) => void;
  handleSliderChange: (field: keyof MCPServerConfig) => (_event: Event, newValue: number | number[]) => void;
  handleSave: () => void;
  handleTestConnection: () => Promise<void>;
}

export function useServerEditDialog(
  server: MCPServerConfig | null,
  isNew: boolean,
  onSave: (server: MCPServerConfig) => void,
  onClose: () => void,
): ServerEditDialogState {
  const [editedServer, setEditedServer] = useState<MCPServerConfig | null>(server);
  const [originalApiKey, setOriginalApiKey] = useState<string>('');
  const [testingConnection, setTestingConnection] = useState(false);
  const [connectionTestResult, setConnectionTestResult] = useState<ConnectionTestResult>(UNTESTED_CONNECTION);

  useEffect(() => {
    setEditedServer(server);
    // Store the original API key for comparison
    if (server) {
      setOriginalApiKey(server.api_key || '');
    }
    // Reset connection test result when dialog opens/closes or server changes
    setConnectionTestResult({ tested: false, success: false, message: '' });
  }, [server, isNew]);

  const setField = (field: keyof MCPServerConfig, value: unknown) => {
    setEditedServer(prev => prev ? {
      ...prev,
      [field]: value
    } : null);
  };

  return {
    editedServer,
    testingConnection,
    connectionTestResult,
    handleTextChange: (field) => (event) => setField(field, event.target.value),
    handleSelectChange: (field) => (event) => setField(field, event.target.value),
    handleSliderChange: (field) => (_event, newValue) => setField(field, newValue as number),
    handleSave: () => {
      if (editedServer) {
        onSave(savePayload(editedServer, isNew, originalApiKey));
        onClose();
      }
    },
    handleTestConnection: async () => {
      if (!editedServer) return;
      await runConnectionTest(editedServer, setTestingConnection, setConnectionTestResult);
    },
  };
}
