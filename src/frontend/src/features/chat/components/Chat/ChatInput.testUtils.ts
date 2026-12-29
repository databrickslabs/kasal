/**
 * Props and DOM helpers shared by the ChatInput test files.
 */
import { vi } from 'vitest';
import { screen, fireEvent } from '@testing-library/react';
import type { ModelConfigResponse } from '../../types/dispatcher';

export const MODELS: ModelConfigResponse[] = [
  { key: 'm1', name: 'Model One', provider: 'databricks' } as ModelConfigResponse,
  { key: 'm2', name: 'Model Two' } as ModelConfigResponse,
];

export const baseProps = {
  onSend: vi.fn(),
  models: MODELS,
  selectedModel: 'm1',
  onModelChange: vi.fn(),
};

export const ta = () => screen.getByPlaceholderText('Ask a question...') as HTMLTextAreaElement;

export const openMenu = () => fireEvent.click(screen.getByLabelText('Composer settings and tools'));
