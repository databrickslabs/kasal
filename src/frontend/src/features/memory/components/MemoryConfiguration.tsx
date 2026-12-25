/**
 * Databricks One-Click Setup Component
 *
 * Simplified setup for Databricks Vector Search memory backend.
 * Just enter workspace URL and click setup - everything else is automatic.
 *
 * The state, effects and handlers live in ./memoryConfiguration/; this file
 * only composes them.
 */

import React from 'react';
import { useMemoryConfiguration } from './memoryConfiguration/useMemoryConfiguration';
import { MemoryConfigLoading } from './memoryConfiguration/MemoryConfigurationFrame';
import { MemoryConfigurationForm } from './memoryConfiguration/MemoryConfigurationForm';

export const MemoryConfiguration: React.FC = () => {
  const memory = useMemoryConfiguration();

  // Show loading state while checking for existing configuration
  if (!memory.hasCheckedInitialConfig) {
    return <MemoryConfigLoading />;
  }

  return <MemoryConfigurationForm memory={memory} />;
};
