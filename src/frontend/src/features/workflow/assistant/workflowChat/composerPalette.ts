/** The builder composer's colours for the current theme. */
export interface ComposerColors {
  surface: string;
  text: string;
  secondary: string;
  muted: string;
  hover: string;
}

const DARK: ComposerColors = {
  surface: '#232930',
  text: '#E8ECEF',
  secondary: '#A0AAB4',
  muted: '#84909C',
  hover: 'rgba(255,255,255,0.07)',
};

const LIGHT: ComposerColors = {
  surface: '#FFFFFF',
  text: '#1B1F23',
  secondary: '#5A6872',
  muted: '#8D99A4',
  hover: '#F2F4F7',
};

export function composerPalette(dark: boolean): ComposerColors {
  return dark ? { ...DARK } : { ...LIGHT };
}
