import { useEffect, useRef, useState } from 'react';

/** Migration log lines, the logs dialog state and the auto-scroll to the newest line. */
export function useMigrationLogs() {
  const [dialogOpen, setDialogOpen] = useState(false);
  const [logs, setLogs] = useState<string[]>([]);
  const endRef = useRef<HTMLDivElement>(null);

  // Auto-scroll migration logs to bottom when new lines are added
  useEffect(() => {
    endRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [logs]);

  return { logs, setLogs, dialogOpen, setDialogOpen, endRef };
}
