import type { StructValue } from '../protocol/schema-types.js';
import { fail, integer, key, long, object, register, type Registry, type ServiceContext, text } from './common.js';
import { nextQuartzTime } from './quartz.js';

type Schedule = StructValue & { scheduleKey: StructValue; activeExecution?: bigint };
type Execution = StructValue & { scheduleKey: StructValue; state: number; lastUpdate: number };

function scheduleKey(value: unknown) {
  const k = object(value), name = text(k.scheduleName), namespace = text(k.clusterNamespace);
  if (!name || !namespace || name.length > 256 || namespace.length > 256) {
    fail('InvalidInputException', 'A schedule name and cluster namespace are required');
  }
  return key('schedule', '', '', '', JSON.stringify([namespace, name]));
}

function executionKey(id: bigint) { return key('scheduledExecution', '', '', '', id.toString().padStart(20, '0')); }
function enabled(ctx: ServiceContext): void {
  if (ctx.settings.config['metastore.scheduled.queries.enabled']?.toLowerCase() === 'false') {
    fail('MetaException', 'Scheduled queries are disabled');
  }
}
function setting(ctx: ServiceContext, name: string, fallback: number): number {
  const value = ctx.settings.config['metastore.scheduled.queries.' + name];
  return value !== undefined && /^-?\d+$/.test(value) ? Number(value) : fallback;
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
  if (schedule.activeExecution === id) delete schedule.activeExecution;
  if (state === 2 || state === 4) {
    const disable = setting(ctx, 'autodisable.count', 0);
    const skip = setting(ctx, 'skip.opportunities.after.failures', 0);
    if (disable > 0 || skip > 0) {
      const history = (await ctx.tx.list<Execution>({ kind: 'scheduledExecution' })).reverse()
        .filter(row => scheduleKey(row.value.scheduleKey).key === address_.key);
      let failures = 0;
      for (const row of history) {
        if (row.value.state !== 2 && row.value.state !== 4) break;
        failures++;
      }
      if (disable > 0 && failures >= disable) {
        schedule.enabled = false;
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
  }
  await ctx.tx.put(address_, schedule);
}

export async function maintainSchedules(ctx: ServiceContext): Promise<void> {
  const timeout = setting(ctx, 'execution.timeout', 120);
  if (timeout < 0) return;
  const cutoff = ctx.now() - timeout;
  for (const row of await ctx.tx.list<Execution>({ kind: 'scheduledExecution' })) {
    if (row.value.state <= 1 && row.value.lastUpdate <= cutoff) {
      await progress(ctx, BigInt(row.key.key), 4, { errorMessage: 'Scheduled query execution timed out' });
    }
  }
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
      for (const row of await ctx.tx.list<Execution>({ kind: 'scheduledExecution' })) {
        if (scheduleKey(row.value.scheduleKey).key === address.key) await ctx.tx.delete(row.key);
      }
      return;
    }
    const expression = text(input.schedule);
    const calculated = nextQuartzTime(expression, ctx.now());
    const next = type === 2 && input.nextExecution !== undefined ? integer(input.nextExecution) : calculated;
    const schedule: Schedule = { scheduleKey: input.scheduleKey as StructValue, enabled: input.enabled === true,
      schedule: expression, user: text(input.user), query: text(input.query),
      ...(next !== undefined ? { nextExecution: next } : {}),
      ...(old?.activeExecution !== undefined ? { activeExecution: old.activeExecution } : {}),
    };
    await ctx.tx.put(address, schedule);
  });
  register(registry, ['get_scheduled_query'], false, async (ctx, args) => {
    const schedule = await ctx.tx.get<Schedule>(scheduleKey(args[0]));
    if (!schedule) fail('NoSuchObjectException', 'Scheduled query does not exist');
    const { activeExecution: _active, ...value } = schedule;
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
