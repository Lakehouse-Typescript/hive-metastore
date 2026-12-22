// Canonical values keep comparisons independent of the host time zone and
// floating-point precision.
export function hiveDate(year: number, month: number, day: number): string | undefined {
  if (!Number.isInteger(year) || year < 0 || year > 9999 || month < 1 || month > 12) return undefined;
  const leap = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const days = [31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
  if (!Number.isInteger(month) || !Number.isInteger(day) || day < 1 || day > days[month - 1]!) return undefined;
  return String(year).padStart(4, '0') + '-' + String(month).padStart(2, '0') + '-' + String(day).padStart(2, '0');
}

export function hiveTimestamp(date: string, hour: number, minute: number, second: number, nano: number): string | undefined {
  if (![hour, minute, second, nano].every(Number.isInteger) || hour < 0 || hour > 23 ||
      minute < 0 || minute > 59 || second < 0 || second > 59 || nano < 0 || nano > 999999999) return undefined;
  return date + ' ' + [hour, minute, second].map(n => String(n).padStart(2, '0')).join(':') +
    '.' + String(nano).padStart(9, '0');
}

export function parseHiveTemporal(value: string, timestamp: boolean): string | null | undefined {
  // Java's String.trim removes ASCII control characters through space.
  const input = value.replace(/^[\x00-\x20]+|[\x00-\x20]+$/g, '');
  const match = /^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?)?$/.exec(input);
  if (!match) return /^[a-z]+$/i.test(input) || !input ? null : undefined;
  // Hive versions use different calendars for the year zero.
  if (match[1] === '0000') return undefined;
  const date = hiveDate(Number(match[1]), Number(match[2]), Number(match[3]));
  if (!date) return undefined;
  if (!timestamp) return date;
  return hiveTimestamp(date, Number(match[4] ?? 0), Number(match[5] ?? 0), Number(match[6] ?? 0),
    Number((match[7] ?? '').padEnd(9, '0')));
}

export function decimalType(type: string): { precision: number; scale: number } | undefined {
  const match = /^decimal\((\d{1,2}),(\d{1,2})\)$/.exec(type);
  if (!match) return undefined;
  const precision = Number(match[1]), scale = Number(match[2]);
  return precision >= 1 && precision <= 38 && scale <= precision ? { precision, scale } : undefined;
}

// Scale to 38 places so every Hive decimal can be compared as an integer.
export function scaledHiveDecimal(magnitude: bigint, scale: number, sign: number): bigint | undefined {
  if (magnitude < 0n || magnitude >= 10n ** 38n || !Number.isInteger(scale) || scale < 0 || scale > 38 ||
      ![-1, 0, 1].includes(sign) || (sign === 0) !== (magnitude === 0n)) return undefined;
  return BigInt(sign) * magnitude * 10n ** BigInt(38 - scale);
}

export function parseHiveDecimal(value: string, type: string): bigint | null | undefined {
  const spec = decimalType(type);
  if (!spec || value.length > 128) return undefined;
  // Only spaces are consistently accepted as padding across Hive versions.
  const input = value.replace(/^ +| +$/g, ''), match = /^([+-]?)(\d+)(?:\.(\d*))?$/.exec(input);
  if (!match) return /^[a-z]+$/i.test(input) || !input ? null : undefined;
  const fraction = match[3] ?? '', digits = (match[2]! + fraction).replace(/^0+/, '') || '0';
  if (digits.length > 38 || fraction.length > 38) return undefined;
  let magnitude = BigInt(digits);
  if (fraction.length > spec.scale) {
    const divisor = 10n ** BigInt(fraction.length - spec.scale);
    magnitude = (magnitude + divisor / 2n) / divisor;
  } else magnitude *= 10n ** BigInt(spec.scale - fraction.length);
  const integerDigits = magnitude === 0n ? 0 : (magnitude / 10n ** BigInt(spec.scale)).toString().length;
  if (magnitude / 10n ** BigInt(spec.scale) !== 0n && integerDigits > spec.precision - spec.scale) return null;
  return scaledHiveDecimal(magnitude, spec.scale, magnitude === 0n ? 0 : match[1] === '-' ? -1 : 1);
}

export function charType(type: string): { kind: 'char' | 'varchar'; length: number } | undefined {
  const match = /^(char|varchar)\((\d{1,5})\)$/.exec(type);
  if (!match) return undefined;
  const kind = match[1] as 'char' | 'varchar', length = Number(match[2]);
  return length >= 1 && length <= (kind === 'char' ? 255 : 65535) ? { kind, length } : undefined;
}

export function hiveCharValue(value: string, kind: 'char' | 'varchar', length: number): string {
  const truncated = Array.from(value).slice(0, length).join('');
  return kind === 'char' ? truncated.replace(/ +$/, '') : truncated;
}
