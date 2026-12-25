import React from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, fireEvent } from '@testing-library/react';

const oauth = {
  accessToken: null as string | null,
  isAuthenticated: false,
  isLoading: false,
  error: null as string | null,
  userEmail: null as string | null,
  expiresAt: null,
  signIn: vi.fn(),
  signOut: vi.fn(),
  handleCallback: vi.fn(),
};
vi.mock('../../../../../hooks/usePowerBIOAuth', () => ({ usePowerBIOAuth: () => oauth }));

import { PowerBIHierarchiesConfigSelector } from '../PowerBIHierarchiesConfigSelector';
import { PowerBIFieldParametersConfigSelector } from '../PowerBIFieldParametersConfigSelector';
import { PowerBIReportReferencesConfigSelector } from '../PowerBIReportReferencesConfigSelector';
import { PowerBIDaxExecutorConfigSelector } from '../PowerBIDaxExecutorConfigSelector';

type Selector = React.FC<{ value: Record<string, unknown>; onChange: (v: Record<string, unknown>) => void; disabled?: boolean }>;

const SELECTORS: Array<[string, Selector, string]> = [
  ['Hierarchies', PowerBIHierarchiesConfigSelector as Selector, 'dataset_id'],
  ['Field Parameters', PowerBIFieldParametersConfigSelector as Selector, 'dataset_id'],
  ['Report References', PowerBIReportReferencesConfigSelector as Selector, 'report_id'],
  ['DAX Executor', PowerBIDaxExecutorConfigSelector as Selector, 'dax_query'],
];

const renderSelector = (Selector: Selector, value: Record<string, unknown> = {}) => {
  const onChange = vi.fn();
  render(<Selector value={value} onChange={onChange} />);
  return onChange;
};

beforeEach(() => {
  oauth.accessToken = null;
  oauth.isAuthenticated = false;
  oauth.userEmail = null;
});

describe.each(SELECTORS)('%s selector', (_name, Selector, placeholderField) => {
  it('switches to dynamic mode with execution-input placeholders', () => {
    const onChange = renderSelector(Selector);
    fireEvent.click(screen.getByText('Dynamic'));
    const next = onChange.mock.calls[0][0];
    expect(next.mode).toBe('dynamic');
    expect(next.workspace_id).toBe('{workspace_id}');
    expect(next[placeholderField]).toBe(`{${placeholderField}}`);
    expect(next.access_token).toBe('{access_token}');
  });

  it('shows the service principal fields by default and edits a field', () => {
    const onChange = renderSelector(Selector, { tenant_id: '' });
    fireEvent.change(screen.getByLabelText(/Tenant ID/), { target: { value: 'tenant-1' } });
    expect(onChange).toHaveBeenCalledWith({ tenant_id: 'tenant-1' });
  });

  it('switches auth method and clears the unused credentials', () => {
    const onChange = renderSelector(Selector, { client_secret: 's', username: 'u' });
    fireEvent.click(screen.getByText('Service Account'));
    expect(onChange).toHaveBeenCalledWith({
      client_secret: undefined, username: 'u', auth_method: 'service_account', access_token: undefined,
    });
  });

  it('copies the signed-in OAuth token into the config', () => {
    oauth.accessToken = 'AT';
    oauth.isAuthenticated = true;
    oauth.userEmail = 'me@example.com';
    const onChange = renderSelector(Selector, { auth_method: 'user_oauth' });
    expect(onChange).toHaveBeenCalledWith({ auth_method: 'user_oauth', access_token: 'AT' });
    expect(screen.getByText('me@example.com')).toBeInTheDocument();
  });
});
