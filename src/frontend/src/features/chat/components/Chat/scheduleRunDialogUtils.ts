

const WEEKDAY_NAMES = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];

function parseTime(time: string): { h: number; m: number } {
  const [h, m] = time.split(':').map((n) => parseInt(n, 10));
  return { h: Number.isFinite(h) ? h : 9, m: Number.isFinite(m) ? m : 0 };
}

/** The cron line for one plain-language choice. Exported for tests. */
export function composeCron(
  freq: Frequency,
  time: string,
  weekday: number,
  monthday: number,
): string {
  const { h, m } = parseTime(time);
  switch (freq) {
    case 'hourly':
      return `${m} * * * *`;
    case 'daily':
      return `${m} ${h} * * *`;
    case 'weekdays':
      return `${m} ${h} * * 1-5`;
    case 'weekly':
      return `${m} ${h} * * ${weekday}`;
    case 'monthly':
      return `${m} ${h} ${monthday} * *`;
  }
}

function ordinal(n: number): string {
  const s = ['th', 'st', 'nd', 'rd'][n % 100 > 10 && n % 100 < 14 ? 0 : Math.min(n % 10, 4)] ?? 'th';
  return `${n}${s}`;
}

/** "Runs every weekday at 09:00" — what the choice means, in words. */
export function describeChoice(
  freq: Frequency,
  time: string,
  weekday: number,
  monthday: number,
): string {
  const { h, m } = parseTime(time);
  const at = `${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}`;
  switch (freq) {
    case 'hourly':
      return m === 0 ? 'Runs every hour, on the hour' : `Runs every hour at ${m} past`;
    case 'daily':
      return `Runs every day at ${at}`;
    case 'weekdays':
      return `Runs Monday to Friday at ${at}`;
    case 'weekly':
      return `Runs every ${WEEKDAY_NAMES[weekday]} at ${at}`;
    case 'monthly':
      return `Runs on the ${ordinal(monthday)} of every month at ${at}`;
  }
}

export type Frequency = 'hourly' | 'daily' | 'weekdays' | 'weekly' | 'monthly';
