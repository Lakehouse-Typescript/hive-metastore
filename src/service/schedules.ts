import type { StructValue } from '../protocol/schema-types.js';
import { fail, integer, key, long, object, register, type Registry, seconds, type ServiceContext, text } from './common.js';
import { nextQuartzTime } from './quartz.js';

type Schedule = StructValue & { scheduleKey: StructValue; activeExecution?: bigint; failures?: number };
type Execution = StructValue & { scheduleKey: StructValue; state: number; lastUpdate: number };

function scheduleKey(value: unknown) {
  const k = object(value), name = text(k.scheduleName), namespace = text(k.clusterNamespace);
  if (!name || !namespace || name.length > 256 || namespace.length > 256) {
    fail('InvalidInputException', 'A schedule name and cluster namespace are required');
  }
  return key('schedule', '', '', '', JSON.stringify([namespace, name]));
}

function executionKey(id: bigint) { return key('scheduledExecution', '', '', '', id.toString().padStart(20, '0')); }
const settings = 'metastore.scheduled.queries.';
function enabled(ctx: ServiceContext): void {
  if (ctx.config(settings + 'enabled')?.toLowerCase() === 'false') fail('MetaException', 'Scheduled queries are disabled');
}
function count(ctx: ServiceContext, name: string): number { return Number(ctx.config(settings + name) ?? 0) || 0; }
function duration(ctx: ServiceContext, name: string, fallback: number, alias = name): number {
  const value = ctx.config(settings + name) ?? ctx.config(settings + alias);
  return value === undefined ? fallback : value.trim().startsWith('-') ? -1 :
    seconds(value) ?? fail('MetaException', 'Invalid value for ' + settings + name + ': ' + value);
}

async function progress(ctx: ServiceContext, id: bigint, state: number, info: StructValue): Promise<void> {
  const address = executionKey(id), execution = await ctx.tx.get<Execution>(address);
  if (!execution) fail('InvalidOperationException', 'Scheduled execution ' + id + ' does not exist');
  if (state < 1 || state > 4 || execution.state > 1 || execution.state === 1 && ![1, 2, 3, 4].includes(state)) {
    fail('InvalidOperationException', 'Invalid scheduled query state change');
  }
  const now = ctx.now();
  await ctx.tx.put(address, { ...execution, state, lastUpdate: now,
    ...(info.executorQueryId !== undefined ? { executorQueryId: info.executorQueryId } : {}),
    ...(info.errorMessage !== undefined ? { errorMessage: text(info.errorMessage).slice(0, 1000) } : {}),
    ...(state >= 2 ? { endTime: now } : {}),
  });
  if (state < 2) return;
  const address_ = scheduleKey(execution.scheduleKey), schedule = await ctx.tx.get<Schedule>(address_);
  if (!schedule) return;
  // The schedule was replaced after this execution started.
  if (schedule.activeExecution !== id) return;
  delete schedule.activeExecution;
  if (state === 3) delete schedule.failures;
  else {
    const failures = (schedule.failures ?? 0) + 1;
    const disable = count(ctx, 'autodisable.count'), skip = count(ctx, 'skip.opportunities.after.failures');
    schedule.failures = failures;
    if (disable > 0 && failures >= disable) {
      schedule.enabled = false;
      delete schedule.failures;
      const autoId = await ctx.tx.nextId('scheduledExecution');
      await ctx.tx.put(executionKey(autoId), { scheduleKey: execution.scheduleKey, state: 5,
        lastUpdate: now, endTime: now, errorMessage: 'Query disabled after consecutive failures' });
    }
    if (skip > 1 && typeof schedule.nextExecution === 'number') {
      let next: number | undefined = schedule.nextExecution;
      for (let i = 1; i < Math.min(skip, failures) && next !== undefined; i++) {
        next = nextQuartzTime(text(schedule.schedule), next);
      }
      if (next === undefined) delete schedule.nextExecution;
      else schedule.nextExecution = next;
    }
  }
  await ctx.tx.put(address_, schedule);
}

export async function maintainSchedules(ctx: ServiceContext): Promise<void> {
  const timeout = duration(ctx, 'execution.timeout', 120, 'progress.timeout');
  if (timeout < 0) return;
  const cutoff = ctx.now() - timeout;
  for (const { value: schedule } of await ctx.tx.list<Schedule>({ kind: 'schedule' })) {
    if (schedule.activeExecution === undefined) continue;
    const execution = await ctx.tx.get<Execution>(executionKey(schedule.activeExecution));
    if (execution && execution.state <= 1 && execution.lastUpdate <= cutoff) {
      await progress(ctx, schedule.activeExecution, 4, { errorMessage: 'Scheduled query execution timed out' });
    }
  }
}

/** Deletes finished executions past their maximum age. Returns whether more of them remain. */
export async function pruneExecutions(ctx: ServiceContext, limit = 500): Promise<boolean> {
  const cutoff = ctx.now() - duration(ctx, 'execution.max.age', 30 * 86400);
  const rows = await ctx.listAfter<Execution>({ kind: 'scheduledExecution', catalog: '', database: '', table: '' }, '', limit);
  let removed = 0;
  for (const { key: address, value } of rows) {
    if (value.lastUpdate > cutoff) break;
    if (value.state > 1) { await ctx.tx.delete(address); removed++; }
  }
  return removed === limit;
}

export function registerSchedules(registry: Registry): void {
  register(registry, ['scheduled_query_maintenance'], true, async (ctx, args) => {
    enabled(ctx);
    const req = object(args[0]), input = object(req.scheduledQuery), address = scheduleKey(input.scheduleKey);
    const old = await ctx.tx.get<Schedule>(address), type = integer(req.type);
    if (type === 1 && old) fail('AlreadyExistsException', 'Scheduled query already exists');
    if (type !== 1 && type !== 2 && type !== 3) fail('MetaException', 'Invalid schedule request');
    if (type !== 1 && !old) fail('NoSuchObjectException', 'Scheduled query does not exist');
    if (type === 3) {
      await ctx.tx.delete(address);
      if (old?.activeExecution !== undefined) await ctx.tx.delete(executionKey(old.activeExecution));
      return;
    }
    const expression = text(input.schedule);
    const calculated = nextQuartzTime(expression, ctx.now());
    const next = type === 2 && input.nextExecution !== undefined ? integer(input.nextExecution) : calculated;
    const schedule: Schedule = { scheduleKey: input.scheduleKey as StructValue, enabled: input.enabled === true,
      schedule: expression, user: text(input.user), query: text(input.query),
      ...(next !== undefined ? { nextExecution: next } : {}),
      ...(old?.activeExecution !== undefined ? { activeExecution: old.activeExecution } : {}),
      ...(old?.failures !== undefined ? { failures: old.failures } : {}),
    };
    await ctx.tx.put(address, schedule);
  });
  register(registry, ['get_scheduled_query'], false, async (ctx, args) => {
    const schedule = await ctx.tx.get<Schedule>(scheduleKey(args[0]));
    if (!schedule) fail('NoSuchObjectException', 'Scheduled query does not exist');
    const { activeExecution: _active, failures: _failures, ...value } = schedule;
    return value;
  });
  register(registry, ['scheduled_query_poll'], true, async (ctx, args) => {
    enabled(ctx);
    const namespace = text(object(args[0]).clusterNamespace), now = ctx.now();
    const schedules = (await ctx.tx.list<Schedule>({ kind: 'schedule' })).filter(row =>
      row.value.enabled && row.value.activeExecution === undefined &&
      row.value.scheduleKey.clusterNamespace === namespace &&
      typeof row.value.nextExecution === 'number' && row.value.nextExecution <= now,
    ).sort((a, b) => integer(a.value.nextExecution) - integer(b.value.nextExecution));
    const row = schedules[0];
    if (!row) return {};
    const schedule = row.value, id = await ctx.tx.nextId('scheduledExecution');
    const next = nextQuartzTime(text(schedule.schedule), now);
    if (next === undefined) delete schedule.nextExecution;
    else schedule.nextExecution = next;
    schedule.activeExecution = id;
    await ctx.tx.put(row.key, schedule);
    await ctx.tx.put(executionKey(id), { scheduleKey: schedule.scheduleKey, state: 0, lastUpdate: now });
    return { scheduleKey: schedule.scheduleKey, executionId: id,
      query: '/* schedule: ' + text(schedule.scheduleKey.scheduleName) + ' */' + text(schedule.query), user: text(schedule.user) };
  });
  register(registry, ['scheduled_query_progress'], true, async (ctx, args) => {
    enabled(ctx);
    const info = object(args[0]);
    await progress(ctx, long(info.scheduledExecutionId), integer(info.state, -1), info);
  });
}
