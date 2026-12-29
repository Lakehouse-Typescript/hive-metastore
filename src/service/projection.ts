import type { StructValue } from '../protocol/schema-types.js';
import { array, object, text } from './common.js';
import { sqlLike } from './filter.js';

type Selection = { all: boolean; fields: Map<string, Selection> };

type Options = {
  include?: unknown; exclude?: unknown; skipColumns?: boolean;
};

export function projectMetadata(input: StructValue, spec: unknown, options: Options = {}): StructValue {
  return metadataProjector(spec, options)(input);
}

export function metadataProjector(spec: unknown, options: Options = {}): (input: StructValue) => StructValue {
  const projection = spec ? object(spec) : {};
  const fields = array<string>(projection.fieldList);
  const include = text(options.include ?? projection.includeParamKeyPattern);
  const exclude = text(options.exclude ?? projection.excludeParamKeyPattern);
  if (!fields.length && !options.skipColumns && !include && !exclude) return input => input;
  const root: Selection = { all: !fields.length, fields: new Map() };
  for (const field of fields) {
    let node = root;
    const path = field.replace(/^(table|partition)\./i, '').split('.').filter(Boolean);
    for (const part of path) {
      const name = part.toLowerCase();
      let child = node.fields.get(name);
      if (!child) { child = { all: false, fields: new Map() }; node.fields.set(name, child); }
      node = child;
    }
    node.all = true;
  }
  const select = (value: unknown, selection: Selection): unknown => {
    if (selection.all || value === undefined || value === null) return value;
    if (Array.isArray(value)) return value.map(item => select(item, selection));
    if (typeof value !== 'object' || value instanceof Uint8Array) return value;
    return Object.fromEntries(Object.entries(object(value)).flatMap(([name, item]) => {
      const child = selection.fields.get(name.toLowerCase());
      return child ? [[name, select(item, child)]] : [];
    }));
  };
  return input => {
    const result = structuredClone(select(input, root)) as StructValue;
    if (result.parameters && (include || exclude)) {
      result.parameters = Object.fromEntries(Object.entries(object(result.parameters))
        .filter(([name]) => (!include || sqlLike(name, include)) && (!exclude || !sqlLike(name, exclude))));
    }
    if (options.skipColumns && result.sd) delete object(result.sd).cols;
    return result;
  };
}
