import type { StructValue } from '../protocol/schema-types.js';
import { array, fail, integer, key, object, register, type Registry, type ServiceContext, text } from './common.js';

type Plan = {
  plan: StructValue;
  pools: StructValue[];
  mappings: StructValue[];
  triggers: StructValue[];
  poolTriggers: StructValue[];
};

function namespace(value: unknown): string { return text(value, 'default').trim().toLowerCase() || 'default'; }
function name(value: unknown): string {
  const result = text(value).trim().toLowerCase();
  if (!result) fail('InvalidObjectException', 'A name is required');
  return result;
}
function address(ns: string, plan: string) { return key('resourcePlan', ns, '', '', plan); }
function poolPath(value: unknown): string { return name(value); }
function requireParent(plan: Plan, path: string): void {
  if (path.includes('.') && !getChild(plan.pools, 'poolPath', parent(path))) {
    fail('NoSuchObjectException', 'The parent of pool ' + path + ' does not exist');
  }
}
function checkPolicy(value: unknown): void {
  if (value !== undefined && !['FAIR', 'FIFO'].includes(text(value).toUpperCase())) {
    fail('InvalidOperationException', 'Invalid scheduling policy ' + text(value));
  }
}
function parent(path: string): string { return path.includes('.') ? path.slice(0, path.lastIndexOf('.')) : ''; }
function emptyPlan(plan: StructValue): Plan { return { plan, pools: [], mappings: [], triggers: [], poolTriggers: [] }; }

async function getPlan(ctx: ServiceContext, ns: string, plan: string, editable = false): Promise<Plan> {
  const value = await ctx.tx.get<Plan>(address(ns, plan));
  if (!value) return fail('NoSuchObjectException', 'Resource plan ' + plan + ' does not exist');
  if (editable && value.plan.status !== 3) fail('InvalidOperationException', 'Resource plan must be disabled to edit it');
  return value;
}

async function plans(ctx: ServiceContext, ns: string): Promise<Plan[]> {
  return (await ctx.tx.list<Plan>({ kind: 'resourcePlan', catalog: ns })).map(row => row.value);
}

function rename(plan: Plan, next: string): Plan {
  return {
    ...plan, plan: { ...plan.plan, name: next },
    pools: plan.pools.map(p => ({ ...p, resourcePlanName: next })),
    triggers: plan.triggers.map(t => ({ ...t, resourcePlanName: next })),
    mappings: plan.mappings.map(m => ({ ...m, resourcePlanName: next })),
  };
}

function validate(plan: Plan): { errors: string[]; warnings: string[] } {
  const errors: string[] = [], warnings: string[] = [];
  const parallelism = plan.plan.queryParallelism === undefined ? undefined : integer(plan.plan.queryParallelism);
  if (parallelism !== undefined && parallelism < 1) errors.push('Resource plan query parallelism must be positive');
  const children = new Map<string, number>(), paths = new Set(plan.pools.map(p => text(p.poolPath)));
  let total = 0;
  for (const pool of plan.pools) {
    const path = text(pool.poolPath), p = parent(path);
    const fraction = Number(pool.allocFraction ?? 0);
    if (!Number.isFinite(fraction) || fraction < 0) errors.push('Invalid allocation for pool ' + path);
    children.set(p, (children.get(p) ?? 0) + fraction);
    if (p && !paths.has(p)) errors.push('Pool parent does not exist: ' + p);
    const count = integer(pool.queryParallelism);
    if (count < 1) errors.push('Invalid query parallelism for pool ' + path);
    total += count;
    if (pool.schedulingPolicy && !['FAIR', 'FIFO'].includes(text(pool.schedulingPolicy).toUpperCase())) {
      errors.push('Invalid scheduling policy for pool ' + path);
    }
  }
  if (children.has('') && Math.abs((children.get('') ?? 0) - 1) > 0.00001) errors.push('Root pool allocations must sum to 1');
  for (const [path, fraction] of children) if (path && fraction > 1.00001) errors.push('Pool allocations exceed 1: ' + path);
  if (parallelism !== undefined && total > parallelism) errors.push('Pool query parallelism exceeds resource plan parallelism');
  else if (parallelism !== undefined && total < parallelism) warnings.push('Pool query parallelism is below resource plan parallelism');
  return { errors, warnings };
}

function getChild(items: StructValue[], field: string, value: string): StructValue | undefined {
  return items.find(item => text(item[field]).toLowerCase() === value);
}

function requirePool(plan: Plan, path: string): StructValue {
  return getChild(plan.pools, 'poolPath', path) ?? fail('NoSuchObjectException', 'Pool ' + path + ' does not exist');
}

export function registerWorkload(registry: Registry): void {
  register(registry, ['create_resource_plan', 'get_resource_plan', 'get_active_resource_plan', 'get_all_resource_plans',
    'alter_resource_plan', 'validate_resource_plan', 'drop_resource_plan'], true, async (ctx, args) => {
    const req = object(args[0]);
    if (ctx.method === 'create_resource_plan') {
      const input = object(req.resourcePlan), ns = namespace(input.ns), n = name(input.name);
      if (await ctx.tx.get(address(ns, n))) fail('AlreadyExistsException', 'Resource plan already exists');
      let plan = emptyPlan({ ...input, name: n, ns, status: 3 });
      if (req.copyFrom) {
        const source = await getPlan(ctx, ns, name(req.copyFrom));
        plan = rename(structuredClone(source), n);
        plan.plan.status = 3;
      } else {
        if (input.queryParallelism !== undefined && integer(input.queryParallelism) < 1) {
          fail('InvalidObjectException', 'Query parallelism must be positive');
        }
        const size = Number(ctx.config('metastore.wm.default.pool.size') ?? 4);
        if (size > 0) {
          plan.pools.push({ resourcePlanName: n, poolPath: 'default', allocFraction: 1,
            queryParallelism: input.queryParallelism ?? size, ns });
          plan.plan.defaultPoolPath = 'default';
        }
      }
      await ctx.tx.put(address(ns, n), plan);
      return {};
    }
    const ns = namespace(req.ns);
    if (ctx.method === 'get_all_resource_plans') return { resourcePlans: (await plans(ctx, ns)).map(p => p.plan) };
    if (ctx.method === 'get_active_resource_plan') {
      const active = (await plans(ctx, ns)).find(p => p.plan.status === 1);
      return active ? { resourcePlan: active } : {};
    }
    const n = req.resourcePlanName ? name(req.resourcePlanName) : undefined;
    const current = n ? await getPlan(ctx, ns, n) :
      (await plans(ctx, ns)).find(p => p.plan.status === 1) ?? fail('NoSuchObjectException', 'No active resource plan');
    const oldName = text(current.plan.name);
    if (ctx.method === 'get_resource_plan') return { resourcePlan: current };
    if (ctx.method === 'validate_resource_plan') return validate(current);
    if (ctx.method === 'drop_resource_plan') {
      if (current.plan.status === 1) fail('InvalidOperationException', 'Cannot drop the active resource plan');
      await ctx.tx.delete(address(ns, oldName));
      return {};
    }
    const change = object(req.resourcePlan);
    if (Number(Boolean(req.isEnableAndActivate)) + Number(Boolean(req.isForceDeactivate)) + Number(Boolean(req.isReplace)) > 1) {
      fail('MetaException', 'Multiple status flags are set');
    }
    if (change.ns && namespace(change.ns) !== ns) fail('InvalidOperationException', 'Cannot change the namespace');
    if (req.isReplace) {
      if (!n || (!change.name && change.status !== 1)) fail('InvalidOperationException', 'A replacement target is required');
      const target = change.name ? await getPlan(ctx, ns, name(change.name)) :
        (await plans(ctx, ns)).find(p => p.plan.status === 1) ?? fail('NoSuchObjectException', 'No active resource plan');
      const targetName = text(target.plan.name);
      if (targetName === oldName) fail('InvalidOperationException', 'A plan cannot replace itself');
      let backup = targetName + '_old_' + Date.now(), i = 0;
      while (await ctx.tx.get(address(ns, backup))) backup = targetName + '_old_' + Date.now() + '_' + ++i;
      const previous = rename(target, backup), replacement = rename(current, targetName);
      previous.plan.status = 3;
      replacement.plan.status = target.plan.status;
      await ctx.tx.delete(address(ns, oldName));
      await ctx.tx.put(address(ns, backup), previous);
      await ctx.tx.put(address(ns, targetName), replacement);
      return replacement.plan.status === 1 ? { fullResourcePlan: replacement } : {};
    }
    const status = change.status === undefined ? undefined : integer(change.status);
    const edits = change.name !== undefined || change.isSetQueryParallelism || change.isSetDefaultPoolPath;
    if (edits && (status !== undefined || current.plan.status !== 3)) {
      fail('InvalidOperationException', 'Resource plan must be disabled to edit it');
    }
    if (change.name !== undefined) {
      const next = name(change.name);
      if (next !== oldName && await ctx.tx.get(address(ns, next))) fail('AlreadyExistsException', 'Resource plan already exists');
      Object.assign(current, rename(current, next));
    }
    if (change.isSetQueryParallelism) {
      if (change.queryParallelism === undefined) delete current.plan.queryParallelism;
      else {
        if (integer(change.queryParallelism) < 1) fail('InvalidOperationException', 'Query parallelism must be positive');
        current.plan.queryParallelism = change.queryParallelism;
      }
    }
    if (change.isSetDefaultPoolPath) {
      if (change.defaultPoolPath === undefined) delete current.plan.defaultPoolPath;
      else current.plan.defaultPoolPath = requirePool(current, poolPath(change.defaultPoolPath)).poolPath;
    }
    const changed = status !== undefined && status !== current.plan.status;
    if (changed) {
      const old = integer(current.plan.status);
      if (![1, 2, 3].includes(status) || old === 1 && !req.isForceDeactivate ||
          old === 3 && status === 1 && !req.isEnableAndActivate) {
        fail('InvalidOperationException', 'Invalid resource plan status change');
      }
      if (status !== 3) {
        const errors = validate(current).errors;
        if (errors.length) fail('InvalidOperationException', 'Invalid resource plan: ' + errors.join(', '));
      }
      if (status === 1) {
        for (const other of await plans(ctx, ns)) {
          if (other.plan.status === 1 && other.plan.name !== oldName) {
            other.plan.status = 2;
            await ctx.tx.put(address(ns, text(other.plan.name)), other);
          }
        }
      }
      current.plan.status = status;
    }
    const next = text(current.plan.name);
    if (next !== oldName) await ctx.tx.delete(address(ns, oldName));
    await ctx.tx.put(address(ns, next), current);
    return changed && status === 1 ? { fullResourcePlan: current } : {};
  });

  register(registry, ['create_wm_trigger', 'alter_wm_trigger', 'drop_wm_trigger', 'get_triggers_for_resourceplan',
    'create_wm_pool', 'alter_wm_pool', 'drop_wm_pool', 'create_or_update_wm_mapping', 'drop_wm_mapping',
    'create_or_drop_wm_trigger_to_pool_mapping'], true, async (ctx, args) => {
    const req = object(args[0]);
    const item = req.trigger ?? req.pool ?? req.mapping;
    const input = item ? object(item) : req;
    const ns = namespace(input.ns), n = name(input.resourcePlanName);
    const plan = await getPlan(ctx, ns, n, ctx.method !== 'get_triggers_for_resourceplan');
    if (ctx.method === 'get_triggers_for_resourceplan') return { triggers: plan.triggers };
    if (ctx.method.includes('trigger_to_pool')) {
      const trigger = name(req.triggerName), path = poolPath(req.poolPath);
      requirePool(plan, path);
      if (!getChild(plan.triggers, 'triggerName', trigger)) fail('NoSuchObjectException', 'Trigger does not exist');
      const found = plan.poolTriggers.some(p => p.pool === path && p.trigger === trigger);
      if (req.drop) plan.poolTriggers = plan.poolTriggers.filter(p => p.pool !== path || p.trigger !== trigger);
      else if (!found) plan.poolTriggers.push({ pool: path, trigger, ns });
    } else if (ctx.method.includes('mapping')) {
      const type = text(input.entityType).trim().toUpperCase(), entity = name(input.entityName);
      if (!['USER', 'GROUP', 'APPLICATION'].includes(type)) fail('InvalidObjectException', 'Invalid mapping type');
      const index = plan.mappings.findIndex(m => m.entityType === type && m.entityName === entity);
      if (ctx.method === 'drop_wm_mapping') {
        if (index < 0) fail('NoSuchObjectException', 'Mapping does not exist');
        plan.mappings.splice(index, 1);
      } else {
        if (input.poolPath) requirePool(plan, poolPath(input.poolPath));
        if (req.update && index < 0) fail('NoSuchObjectException', 'Mapping does not exist');
        if (!req.update && index >= 0) fail('AlreadyExistsException', 'Mapping already exists');
        const value = { ...input, resourcePlanName: n, entityType: type, entityName: entity, ns };
        if (index < 0) plan.mappings.push(value);
        else plan.mappings[index] = { ...plan.mappings[index], ...value };
      }
    } else if (ctx.method.includes('pool')) {
      const path = poolPath(ctx.method === 'alter_wm_pool' ? req.poolPath ?? input.poolPath : input.poolPath);
      const old = getChild(plan.pools, 'poolPath', path);
      if (ctx.method === 'create_wm_pool') {
        if (old) fail('AlreadyExistsException', 'Pool already exists');
        requireParent(plan, path);
        checkPolicy(input.schedulingPolicy);
        plan.pools.push({ ...input, resourcePlanName: n, poolPath: path, ns });
      } else {
        if (!old) fail('NoSuchObjectException', 'Pool does not exist');
        if (ctx.method === 'drop_wm_pool') {
          if (plan.plan.defaultPoolPath === path || plan.pools.some(p => parent(text(p.poolPath)) === path) ||
              plan.mappings.some(m => m.poolPath === path)) fail('InvalidOperationException', 'Pool is in use');
          plan.pools = plan.pools.filter(p => p !== old);
          plan.poolTriggers = plan.poolTriggers.filter(p => p.pool !== path);
        } else {
          if (input.isSetSchedulingPolicy) checkPolicy(input.schedulingPolicy);
          const next = poolPath(input.poolPath ?? path);
          if (next !== path) {
            if (getChild(plan.pools, 'poolPath', next)) fail('AlreadyExistsException', 'Pool already exists');
            requireParent(plan, next);
            if (next.startsWith(path + '.')) fail('InvalidOperationException', 'A pool cannot contain itself');
            const move = (value: unknown): unknown => typeof value === 'string' &&
              (value === path || value.startsWith(path + '.')) ? next + value.slice(path.length) : value;
            for (const p of plan.pools) p.poolPath = move(p.poolPath);
            for (const m of plan.mappings) m.poolPath = move(m.poolPath);
            for (const p of plan.poolTriggers) p.pool = move(p.pool);
            plan.plan.defaultPoolPath = move(plan.plan.defaultPoolPath);
          }
          for (const field of ['allocFraction', 'queryParallelism']) if (input[field] !== undefined) old[field] = input[field];
          if (input.isSetSchedulingPolicy) old.schedulingPolicy = input.schedulingPolicy;
        }
      }
    } else {
      const trigger = name(input.triggerName), old = getChild(plan.triggers, 'triggerName', trigger);
      if (ctx.method === 'create_wm_trigger') {
        if (old) fail('AlreadyExistsException', 'Trigger already exists');
        plan.triggers.push({ ...input, resourcePlanName: n, triggerName: trigger, ns });
      } else {
        if (!old) fail('NoSuchObjectException', 'Trigger does not exist');
        if (ctx.method === 'drop_wm_trigger') {
          plan.triggers = plan.triggers.filter(t => t !== old);
          plan.poolTriggers = plan.poolTriggers.filter(p => p.trigger !== trigger);
        } else for (const field of ['triggerExpression', 'actionExpression', 'isInUnmanaged']) {
          if (input[field] !== undefined) old[field] = input[field];
        }
      }
    }
    await ctx.tx.put(address(ns, n), plan);
    return {};
  });
}
