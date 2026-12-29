import { useEffect, useState } from 'react'
import type { DeckTheme } from '@/a2ui/lib/deckThemes'

// Persist the user's deck/quiz theme pick, but NAMESPACED by the current workspace
// default. A plain `localStorage.getItem(key) || defaultId` seed is buggy: an
// earlier build auto-persists its default (e.g. 'midnight' when no workspace
// palette existed), and that stale value then shadows a freshly-baked workspace
// palette on the next export — so the deck opens on Midnight and the workspace
// branding is ignored. Keying the stored pick by `base: defaultId` fixes it: when a
// new export changes the baked default, the old pick is discarded and the workspace
// theme surfaces; an explicit switch within the SAME config still persists. Legacy
// plain-string values fail the JSON parse and fall through to the workspace default.
export function useDeckThemeChoice(
  storageKey: string,
  themes: DeckTheme[],
  defaultId: string,
): [string, (id: string) => void] {
  const [themeId, setThemeId] = useState<string>(() => {
    try {
      const v = JSON.parse(localStorage.getItem(storageKey) || 'null') as
        | { base?: string; pick?: string }
        | null
      if (v && v.base === defaultId && v.pick && themes.some((t) => t.id === v.pick)) {
        return v.pick
      }
    } catch {
      /* legacy/plain value — ignore and use the workspace default */
    }
    return defaultId
  })
  useEffect(() => {
    localStorage.setItem(storageKey, JSON.stringify({ base: defaultId, pick: themeId }))
  }, [storageKey, defaultId, themeId])
  return [themeId, setThemeId]
}
