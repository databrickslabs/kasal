// The UI choices that survive a reload: sidebar open/closed, dark mode and the
// answer mode.
import { useEffect, useState } from 'react'

export function useUiPrefs() {
  const [sidebarOpen, setSidebarOpen] = useState<boolean>(
    () => localStorage.getItem('kasal.sidebar') !== 'closed',
  )
  const [dark, setDark] = useState<boolean>(() => localStorage.getItem('kasal.theme') === 'dark')
  const [mode, setMode] = useState<string>(() => localStorage.getItem('kasal.mode') || 'research')
  useEffect(() => {
    localStorage.setItem('kasal.sidebar', sidebarOpen ? 'open' : 'closed')
  }, [sidebarOpen])
  useEffect(() => {
    localStorage.setItem('kasal.mode', mode)
  }, [mode])
  // Dark mode: toggle the `dark` class on <html> (drives the CSS-var theme) and persist.
  useEffect(() => {
    document.documentElement.classList.toggle('dark', dark)
    localStorage.setItem('kasal.theme', dark ? 'dark' : 'light')
  }, [dark])
  return { sidebarOpen, setSidebarOpen, dark, setDark, mode, setMode }
}
