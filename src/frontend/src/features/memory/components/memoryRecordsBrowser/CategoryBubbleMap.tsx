import React from 'react';
import { Alert, Box, Chip, Tooltip, Typography } from '@mui/material';
import { type CategoryStat, importanceColor } from '../memoryData';

interface CategoryBubbleProps {
  cat: CategoryStat;
  maxCount: number;
  active: boolean;
  onToggle: (key: string) => void;
}

const CategoryBubble: React.FC<CategoryBubbleProps> = ({ cat, maxCount, active, onToggle }) => {
  const scale = 0.6 + (cat.count / maxCount) * 1.4; // 0.6x – 2x
  return (
    <Tooltip
      arrow
      title={
        <Box>
          <Typography variant="caption">
            {cat.count} record{cat.count === 1 ? '' : 's'} · avg importance{' '}
            {cat.avgImportance.toFixed(2)}
          </Typography>
          {cat.variants.size > 1 && (
            <Typography variant="caption" sx={{ display: 'block', opacity: 0.8 }}>
              Variants: {[...cat.variants].join(', ')}
            </Typography>
          )}
        </Box>
      }
    >
      <Chip
        label={
          <Box component="span" sx={{ display: 'inline-flex', alignItems: 'center', gap: 0.5 }}>
            <span>{cat.label}</span>
            <Box
              component="span"
              sx={{
                fontSize: `${0.65 * scale}rem`,
                opacity: 0.7,
                fontWeight: 700,
              }}
            >
              {cat.count}
            </Box>
          </Box>
        }
        onClick={() => onToggle(cat.key)}
        variant={active ? 'filled' : 'outlined'}
        color={active ? 'primary' : 'default'}
        sx={{
          fontSize: `${0.75 * scale}rem`,
          height: 28 * scale,
          px: scale,
          fontWeight: 600,
          borderWidth: 2,
          borderColor: importanceColor(cat.avgImportance),
          backgroundColor: active ? undefined : `${importanceColor(cat.avgImportance)}18`,
          '& .MuiChip-label': {
            px: 1.25,
          },
        }}
      />
    </Tooltip>
  );
};

interface CategoryBubbleMapProps {
  categories: CategoryStat[];
  activeCategories: Set<string>;
  onToggleCategory: (key: string) => void;
}

/** Category bubble map: categories sized by count, coloured by avg importance. */
export const CategoryBubbleMap: React.FC<CategoryBubbleMapProps> = ({
  categories,
  activeCategories,
  onToggleCategory,
}) => {
  if (!categories.length) {
    return (
      <Alert severity="info">
        Run a crew with memory enabled to populate category insights.
      </Alert>
    );
  }

  const maxCount = Math.max(...categories.map((c) => c.count));
  return (
    <Box
      sx={{
        display: 'flex',
        flexWrap: 'wrap',
        gap: 1.5,
        alignItems: 'center',
        justifyContent: 'center',
        py: 2,
      }}
    >
      {categories.map((cat) => (
        <CategoryBubble
          key={cat.key}
          cat={cat}
          maxCount={maxCount}
          active={activeCategories.has(cat.key)}
          onToggle={onToggleCategory}
        />
      ))}
    </Box>
  );
};
