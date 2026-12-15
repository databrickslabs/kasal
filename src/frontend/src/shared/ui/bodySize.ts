/** A body size in characters as a short label: "1.2 MB", "340 KB". */
export const formatSize = (chars: number): string =>
  chars >= 1_000_000
    ? `${(chars / 1_000_000).toFixed(1)} MB`
    : `${Math.round(chars / 1000)} KB`;
