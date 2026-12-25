import { describe, it, expect } from 'vitest';
import type { CSSProperties } from 'react';
import { EdgeCategory, edgeColors, getEdgeStyleConfig } from './edgeConfig';

describe('getEdgeStyleConfig custom overrides', () => {
  it('applies a custom style on top of the category base', () => {
    const style = getEdgeStyleConfig(EdgeCategory.CREW_TO_CREW, false, { zIndex: 3 } as CSSProperties);
    expect(style.zIndex).toBe(3);
    expect(style.stroke).toBe(edgeColors.crew);
  });

  it('normalises a custom default-blue stroke like getEdgeStyle does', () => {
    const style = getEdgeStyleConfig(EdgeCategory.CREW_TO_CREW, false, { stroke: '#1565c0' } as CSSProperties);
    expect(style.stroke).toBe(edgeColors.primary);
  });

  it('keeps the category base when no custom style is given', () => {
    expect(getEdgeStyleConfig(EdgeCategory.TASK_TO_TASK).strokeDasharray).toBe('12');
  });
});
