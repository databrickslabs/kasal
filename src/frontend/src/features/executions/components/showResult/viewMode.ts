import type { ShowResultViewMode } from './resultRenderContext';

/**
 * The view a result opens in: the A2UI rendering when the result is an A2UI
 * document, then the HTML preview when HTML is detected, otherwise the raw code view.
 */
export function defaultViewMode(result: unknown, hasUiSurface: boolean): ShowResultViewMode {
  if (hasUiSurface) return 'ui';
  const resultString = JSON.stringify(result);
  if (/<[^>]*>/.test(resultString) || resultString.includes('<!DOCTYPE') || resultString.includes('<html')) {
    return 'html';
  }
  return 'code';
}
