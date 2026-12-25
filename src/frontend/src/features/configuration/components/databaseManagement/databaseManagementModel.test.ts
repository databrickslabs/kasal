import { describe, it, expect } from 'vitest';
import {
  connectButtonLabel,
  connectionTestFailureMessage,
  defaultHousekeepingCutoff,
  enableFailureMessage,
  formatSize,
  instanceChipColor,
  mapInstanceStatus,
  missingDatabaseResourceMessage,
} from './databaseManagementModel';

describe('formatSize', () => {
  it('shows sub-megabyte sizes in KB, large ones in GB, the rest in MB', () => {
    expect(formatSize(0.5)).toBe('512.00 KB');
    expect(formatSize(2.5)).toBe('2.50 MB');
    expect(formatSize(2048)).toBe('2.00 GB');
  });
});

describe('mapInstanceStatus', () => {
  it.each([
    ['READY', 'READY'],
    ['AVAILABLE', 'READY'],
    ['RUNNING', 'READY'],
    ['STOPPED', 'STOPPED'],
    ['STOPPING', 'STOPPED'],
    ['CREATING', 'CREATING'],
    ['STARTING', 'CREATING'],
    ['ERROR', 'ERROR'],
    ['FAILED', 'ERROR'],
    ['NOT_FOUND', 'NOT_FOUND'],
  ])('maps %s to %s', (state, status) => {
    expect(mapInstanceStatus(state, null)).toBe(status);
  });

  it('falls back to READY for an unknown state with an endpoint, STOPPED without', () => {
    expect(mapInstanceStatus('PENDING', 'dns.example')).toBe('READY');
    expect(mapInstanceStatus('PENDING', null)).toBe('STOPPED');
    expect(mapInstanceStatus(undefined, '')).toBe('STOPPED');
  });

  it('does not treat prototype keys as states', () => {
    expect(mapInstanceStatus('constructor', null)).toBe('STOPPED');
  });
});

describe('instanceChipColor', () => {
  it('colours the picker chips by state, defaulting to default', () => {
    expect(instanceChipColor('AVAILABLE')).toBe('success');
    expect(instanceChipColor('STOPPING')).toBe('warning');
    expect(instanceChipColor('FAILED')).toBe('error');
    expect(instanceChipColor('CREATING')).toBe('default');
    expect(instanceChipColor(null)).toBe('default');
    expect(instanceChipColor('')).toBe('default');
  });
});

describe('defaultHousekeepingCutoff', () => {
  it('is 30 days before the given date, as YYYY-MM-DD', () => {
    expect(defaultHousekeepingCutoff(new Date('2024-03-31T12:00:00Z'))).toBe('2024-03-01');
  });
});

describe('connectButtonLabel', () => {
  it('labels each setup option', () => {
    expect(connectButtonLabel('use')).toBe('Connect');
    expect(connectButtonLabel('use_expand')).toBe('Connect & Expand Schema');
    expect(connectButtonLabel('schema_only')).toBe('Connect & Create Schema');
    expect(connectButtonLabel('recreate')).toBe('Connect & Migrate');
  });
});

describe('missingDatabaseResourceMessage', () => {
  it('names the client id in both the role and the grant', () => {
    const text = missingDatabaseResourceMessage('sp-1');
    expect(text).toContain('CREATE ROLE `sp-1` LOGIN;');
    expect(text).toContain('GRANT ALL ON SCHEMA public TO `sp-1`;');
    expect(text.endsWith('After completing these steps, click Connect again.')).toBe(true);
  });
});

describe('connectionTestFailureMessage', () => {
  it('gives the remediation for a missing postgres scope, with the client id or a placeholder', () => {
    expect(connectionTestFailureMessage({ error_code: 'MISSING_DATABASE_RESOURCE', client_id: 'sp-1' }))
      .toBe(missingDatabaseResourceMessage('sp-1'));
    expect(connectionTestFailureMessage({ error_code: 'MISSING_DATABASE_RESOURCE' }))
      .toBe(missingDatabaseResourceMessage('<your-service-principal-client-id>'));
  });

  it('reports other failures with the server error or Unknown error', () => {
    expect(connectionTestFailureMessage({ error: 'timeout' }))
      .toBe('Connection test failed: timeout. Verify the instance is running and accessible.');
    expect(connectionTestFailureMessage({}))
      .toBe('Connection test failed: Unknown error. Verify the instance is running and accessible.');
  });
});

describe('enableFailureMessage', () => {
  it('prefers the preflight remediation, then the message, then the default', () => {
    expect(enableFailureMessage({ preflight: { remediation: { summary: 'Grant CREATE' } }, message: 'x' })).toBe('Grant CREATE');
    expect(enableFailureMessage({ message: 'nope', preflight: null })).toBe('nope');
    expect(enableFailureMessage({})).toBe(
      'Lakebase did not connect: preflight diagnostics did not pass. Run diagnostics for details.',
    );
  });
});
