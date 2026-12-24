import { fail } from './common.js';

type Field = {
  values: Set<number>;
  unspecified: boolean;
  last: number[];
  nearest: number[];
  lastWeekday: boolean;
  nth: Array<[number, number]>;
};

const months = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC'];
const weekdays = ['SUN', 'MON', 'TUE', 'WED', 'THU', 'FRI', 'SAT'];

function field(source: string, min: number, max: number, kind: string): Field {
  const result: Field = { values: new Set(), unspecified: source === '?', last: [], nearest: [], lastWeekday: false, nth: [] };
  const invalid = (): never => { throw new Error('Invalid ' + kind); };
  const number = (token: string): number => {
    const names = kind === 'month' ? months : kind === 'weekday' ? weekdays : [];
    const index = names.indexOf(token);
    const value = index >= 0 ? index + 1 : /^\d+$/.test(token) ? Number(token) : NaN;
    if (!Number.isInteger(value) || value < min || value > max) return invalid();
    return value;
  };
  if (source === '?') {
    if (kind !== 'day' && kind !== 'weekday') return invalid();
    return result;
  }
  for (const item of source.split(',')) {
    if (!item) return invalid();
    if (kind === 'day') {
      if (item === 'LW') { result.lastWeekday = true; continue; }
      const last = /^L(?:-(\d+))?$/.exec(item);
      if (last) {
        const offset = Number(last[1] ?? 0);
        if (offset > 30 || last[1] !== undefined && offset < 1) return invalid();
        result.last.push(offset);
        continue;
      }
      const nearest = /^(\d+)W$/.exec(item);
      if (nearest) { result.nearest.push(number(nearest[1]!)); continue; }
    }
    if (kind === 'weekday') {
      const special = /^([A-Z]+|\d+)(L|#([1-5]))$/.exec(item);
      if (special) {
        const day = number(special[1]!);
        if (special[2] === 'L') result.last.push(day);
        else result.nth.push([day, Number(special[3])]);
        continue;
      }
      if (item === 'L') { result.values.add(7); continue; }
    }
    const stepParts = item.split('/');
    if (stepParts.length > 2) return invalid();
    const step = stepParts[1] === undefined ? 1 : /^\d+$/.test(stepParts[1]) ? Number(stepParts[1]) : 0;
    if (!Number.isSafeInteger(step) || step < 1 || step > max) return invalid();
    const range = stepParts[0]!.split('-');
    if (range.length > 2) return invalid();
    const start = range[0] === '*' || stepParts.length > 1 && item.startsWith('/') ? min : number(range[0]!);
    if (range[0] === '*' && range.length > 1) return invalid();
    const end = range[1] !== undefined ? number(range[1]) : range[0] === '*' || stepParts.length > 1 ? max : start;
    if (end < start && kind === 'year') return invalid();
    const width = max - min + 1;
    const length = end >= start ? end - start + 1 : max - start + 1 + end - min + 1;
    for (let n = 0; n < length; n += step) result.values.add(min + (start - min + n) % width);
  }
  return result;
}

function dayMatches(day: number, month: number, year: number, dom: Field, dow: Field): boolean {
  const days = new Date(Date.UTC(year, month + 1, 0)).getUTCDate();
  const weekday = new Date(Date.UTC(year, month, day)).getUTCDay();
  const nearest = (target: number): number => {
    if (target > days) return -1;
    const w = new Date(Date.UTC(year, month, target)).getUTCDay();
    if (w === 6) return target === 1 ? 3 : target - 1;
    if (w === 0) return target === days ? target - 2 : target + 1;
    return target;
  };
  const lastWeekday = nearest(days);
  const dayOk = dom.unspecified || dom.values.has(day) || dom.last.some(n => day === days - n) ||
    dom.nearest.some(n => day === nearest(n)) || dom.lastWeekday && day === lastWeekday;
  const week = weekday + 1;
  const weekOk = dow.unspecified || dow.values.has(week) || dow.last.some(n => week === n && day + 7 > days) ||
    dow.nth.some(([n, occurrence]) => week === n && Math.floor((day - 1) / 7) + 1 === occurrence);
  return dayOk && weekOk;
}

/** Compute the next Quartz occurrence in the process time zone. */
export function nextQuartzTime(expression: string, after: number): number | undefined {
  try {
    const parts = expression.trim().toUpperCase().split(/\s+/);
    if (parts.length !== 6 && parts.length !== 7) throw new Error('Invalid field count');
    const seconds = field(parts[0]!, 0, 59, 'second');
    const minutes = field(parts[1]!, 0, 59, 'minute');
    const hours = field(parts[2]!, 0, 23, 'hour');
    const days = field(parts[3]!, 1, 31, 'day');
    const month = field(parts[4]!, 1, 12, 'month');
    const weeks = field(parts[5]!, 1, 7, 'weekday');
    const years = field(parts[6] ?? '*', 1970, 2099, 'year');
    if (days.unspecified === weeks.unspecified) throw new Error('Exactly one day field must be ?');
    const hourValues = [...hours.values].sort((a, b) => a - b);
    const minuteValues = [...minutes.values].sort((a, b) => a - b);
    const secondValues = [...seconds.values].sort((a, b) => a - b);
    const start = new Date(after * 1000);
    if (!Number.isFinite(start.getTime())) throw new Error('Invalid time');
    let date = Date.UTC(start.getFullYear(), start.getMonth(), start.getDate());
    // The metastore interface holds times as 32-bit seconds, which end in January 2038.
    const end = Date.UTC(2038, 0, 19);
    for (; date < end; date += 86_400_000) {
      const day = new Date(date), y = day.getUTCFullYear(), m = day.getUTCMonth(), d = day.getUTCDate();
      if (!years.values.has(y) || !month.values.has(m + 1) || !dayMatches(d, m, y, days, weeks)) continue;
      const midnight = new Date(y, m, d), tomorrow = new Date(y, m, d + 1);
      const transition = midnight.getTimezoneOffset() !== tomorrow.getTimezoneOffset();
      const sameDay = y === start.getFullYear() && m === start.getMonth() && d === start.getDate();
      const threshold = sameDay && !transition ? start.getHours() * 3600 + start.getMinutes() * 60 + start.getSeconds() : -1;
      let best: number | undefined;
      for (const h of hourValues) for (const min of minuteValues) for (const sec of secondValues) {
        if (h * 3600 + min * 60 + sec <= threshold) continue;
        const candidate = new Date(y, m, d, h, min, sec);
        if (candidate.getFullYear() !== y || candidate.getMonth() !== m || candidate.getDate() !== d ||
            candidate.getHours() !== h || candidate.getMinutes() !== min || candidate.getSeconds() !== sec) continue;
        const times = [candidate.getTime() / 1000];
        if (transition) {
          const offset = tomorrow.getTimezoneOffset() - candidate.getTimezoneOffset();
          if (offset > 0) {
            const repeated = new Date(candidate.getTime() + offset * 60_000);
            if (repeated.getHours() === h && repeated.getMinutes() === min && repeated.getDate() === d) {
              times.push(repeated.getTime() / 1000);
            }
          }
        }
        for (const time of times) if (time > after && (best === undefined || time < best)) best = time;
        if (best !== undefined && !transition) return best;
        if (best !== undefined && times[0]! > best + 7200) return best;
      }
      if (best !== undefined) return best;
    }
    return undefined;
  } catch {
    return fail('InvalidInputException', "Invalid QUARTZ schedule expression: '" + expression + "'");
  }
}
