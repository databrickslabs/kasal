import type { ComposerColors } from './composerPalette';

export function composerPaperSx(dark: boolean, colors: ComposerColors) {
  return {
    position: 'relative', p: 2, borderRadius: '24px',
    backgroundColor: colors.surface, backgroundImage: 'none', color: colors.text,
    boxShadow: dark
      ? '0 2px 16px rgba(0,0,0,0.28), 0 0 0 1px rgba(255,255,255,0.06)'
      : '0 4px 20px rgba(16,24,40,0.055), 0 0 0 1px rgba(16,24,40,0.065)',
    transition: 'box-shadow 150ms ease',
    '&:focus-within': {
      boxShadow: dark
        ? '0 0 0 2px rgba(160,170,180,0.30), 0 4px 18px rgba(0,0,0,0.28)'
        : '0 0 0 2px rgba(90,104,114,0.16), 0 4px 18px rgba(16,24,40,0.08)',
    },
  } as const;
}

export function composerInputSx(colors: ComposerColors) {
  return {
    '& .MuiInputBase-root': {
      padding: 0,
      alignItems: 'flex-start', color: colors.text,
      backgroundColor: 'transparent', fontSize: '0.9375rem', lineHeight: 1.6,
      '& fieldset': { border: 0 },
      '& textarea::placeholder': { color: colors.muted, opacity: 1 },
      '& textarea.Mui-disabled': { WebkitTextFillColor: colors.secondary },
    },
    '& .MuiInputBase-inputMultiline': {
      overflowY: 'auto',
      // Hide scrollbar but keep scroll functionality
      scrollbarWidth: 'none', // Firefox
      msOverflowStyle: 'none', // IE/Edge
      '&::-webkit-scrollbar': {
        display: 'none', // Chrome, Safari, Opera
      },
    },
  } as const;
}

export function composerToolbarSx(colors: ComposerColors) {
  return {
    position: 'relative',
    width: '100%',
    mt: 1,
    minHeight: 32,
    display: 'flex',
    flexWrap: 'wrap',
    alignItems: 'center',
    gap: 0.5,
    backgroundColor: 'transparent',
    '& .MuiIconButton-root': { color: colors.secondary },
  } as const;
}

export function sendButtonSx(dark: boolean, colors: ComposerColors) {
  return {
    padding: '4px',
    backgroundColor: colors.hover,
    '&&': { color: colors.secondary },
    borderRadius: '12px',
    width: 32,
    height: 32,
    minWidth: 32,
    '&:hover': {
      backgroundColor: dark ? '#333C45' : '#E7EBF2',
    },
    '&&.Mui-disabled': {
      backgroundColor: colors.hover,
      color: colors.muted,
    },
  } as const;
}

export const improveButtonSx = {
  width: 32, height: 32, borderRadius: '12px', bgcolor: 'background.subtle', color: 'text.secondary',
} as const;

export function composerShellSx(canvas: boolean, hidden: boolean, hasMessages: boolean) {
  return {
    display: hidden ? 'none' : 'block',
    px: canvas ? 0 : 2.5,
    pt: canvas ? 0 : 0.5,
    pb: canvas || !hasMessages ? 0 : 2.5,
    flexShrink: 0,
    backgroundColor: 'transparent',
  };
}
