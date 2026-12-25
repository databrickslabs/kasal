import { readdirSync, readFileSync, statSync } from 'fs';
import { join } from 'path';

/**
 * Concatenated source of the catalog dialog folder (non-test .ts/.tsx, recursive,
 * sorted). Source-level guards read this so they keep matching after the dialog
 * was split into sibling modules and hooks.
 */
export function readCatalogDialogSource(dir: string = __dirname): string {
  const files: string[] = [];
  const walk = (current: string) => {
    for (const name of readdirSync(current).sort()) {
      const full = join(current, name);
      if (statSync(full).isDirectory()) {
        walk(full);
      } else if (/\.(ts|tsx)$/.test(name) && !/\.test\./.test(name)) {
        files.push(full);
      }
    }
  };
  walk(dir);
  return files.map((file) => readFileSync(file, 'utf-8')).join('\n');
}
